//! [`Groups`]: the replica groups of one node, opened on first use (ADR 0015).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::Raft;
use openraft::ReadPolicy;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver as _;
use openraft::storage::RaftLogStorage as _;
use openraft::type_config::TypeConfigExt as _;
use raftor_domain::BoxFuture;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;
use raftor_raft_store::FjallLogStore;

use crate::network::Network;
use crate::network::Transport;
use crate::op::Op;
use crate::op::Outcome;
use crate::records::Records;
use crate::records::ReplicaConfig;
use crate::rpc::AppendReply;
use crate::rpc::GroupReply;
use crate::rpc::GroupRequest;
use crate::rpc::SnapshotRequest;
use crate::rpc::decode;
use crate::rpc::encode;

/// One open group: its Raft node and its records.
struct Group<C: ReplicaConfig> {
    /// The group's Raft node on this node.
    raft: Raft<C, Records<C>>,
    /// The group's state machine, for reads.
    records: Records<C>,
}

impl<C: ReplicaConfig> Clone for Group<C> {
    fn clone(&self) -> Self {
        Self {
            raft: self.raft.clone(),
            records: self.records.clone(),
        }
    }
}

impl<C: ReplicaConfig> Group<C> {
    /// Whether this node leads the group.
    fn leads(&self) -> bool {
        self.raft.metrics().borrow_watched().state == ServerState::Leader
    }

    /// Whether the group's log on this node is empty: no entry and no vote.
    fn is_empty(&self) -> bool {
        let metrics = self.raft.metrics().borrow_watched().clone();
        metrics.last_log_index.is_none() && metrics.current_term == C::Term::default()
    }
}

/// The replica groups of one node, serving the records of the replicated shards it owns as
/// a [`GrainStorage`].
///
/// A group opens on its first use: when this node, as owner, reads or writes, or when a
/// replica of the shard sends it a request. It runs with automatic elections and heartbeats
/// off; the owner leads it, campaigning until it does, and asks the other replicas to
/// campaign for it while its log is behind (ADR 0015, amendments of 2026-12-07).
pub struct Groups<C: ReplicaConfig> {
    /// This node.
    node: u64,
    /// The database every group's log and snapshot share.
    db: fjall::Database,
    /// The committed control state: owners and replica sets.
    view: Arc<dyn ControlView>,
    /// How requests reach other nodes.
    transport: Arc<dyn Transport>,
    /// Every group's Raft configuration.
    config: Arc<openraft::Config>,
    /// How long one read, write or clear may take, leadership included, before it fails
    /// with [`StorageError::Unavailable`]; nothing else bounds a storage call.
    limit: Duration,
    /// Write the logs without fsync, for deterministic simulation
    /// ([`FjallLogStore::inline_io`]).
    inline_io: bool,
    /// The open groups, by their shard's first hash. A lock held while a group opens, so a
    /// group opens once.
    open: tokio::sync::Mutex<BTreeMap<u64, Group<C>>>,
}

impl<C: ReplicaConfig> Groups<C> {
    /// The groups of node `node`, kept in `db`, which holds nothing else, with openraft's
    /// default timing and a limit of [`DEFAULT_LIMIT`] per operation.
    ///
    /// # Errors
    ///
    /// Fails when the Raft configuration does not validate.
    pub fn new(
        node: u64,
        db: fjall::Database,
        view: Arc<dyn ControlView>,
        transport: Arc<dyn Transport>,
    ) -> io::Result<Self> {
        Ok(Self {
            node,
            db,
            view,
            transport,
            config: Arc::new(group_config(openraft::Config::default())?),
            limit: DEFAULT_LIMIT,
            inline_io: false,
            open: tokio::sync::Mutex::new(BTreeMap::new()),
        })
    }

    /// Time the groups as `config` does. Elections, heartbeats and leader restore stay off
    /// whatever `config` says.
    ///
    /// # Errors
    ///
    /// Fails when the configuration does not validate.
    pub fn raft_config(mut self, config: openraft::Config) -> io::Result<Self> {
        self.config = Arc::new(group_config(config)?);
        Ok(self)
    }

    /// Fail a read, write or clear that takes longer than `limit`.
    #[must_use]
    pub fn limit(mut self, limit: Duration) -> Self {
        self.limit = limit;
        self
    }

    /// Write the logs without fsync and complete every write on the calling task, for
    /// deterministic simulation; never outside tests ([`FjallLogStore::inline_io`]).
    #[must_use]
    pub fn inline_io(mut self) -> Self {
        self.inline_io = true;
        self
    }

    /// Stop every open group, as the node stops. Their logs and snapshots stay.
    pub async fn shutdown(&self) {
        let groups = std::mem::take(&mut *self.open.lock().await);
        for (group, opened) in groups {
            if let Err(error) = opened.raft.shutdown().await {
                tracing::debug!(group, %error, "replica group did not stop cleanly");
            }
        }
    }

    /// Answer `request` from node `from` to group `group`.
    ///
    /// Only a replica of a replicated shard is answered, and only from another replica; a
    /// group opens for nothing else. A campaign starts only for the node this node's control
    /// state names as owner. A replica whose view lags may still help an old owner whose
    /// view lags too. Such an owner writes under its old Epoch, which every record a newer
    /// owner wrote refuses ([`check_write`](raftor_domain::storage::check_write)), as with
    /// every Storage Provider (ADR 0007).
    ///
    /// # Errors
    ///
    /// Fails when the request is refused, when the group cannot open, or when Raft fails.
    pub async fn handle(
        &self,
        from: u64,
        group: u64,
        request: GroupRequest,
    ) -> io::Result<GroupReply> {
        let state = self.view.current();
        let replicas = replicas(&state, group)?;
        if !replicas.contains(&self.node) || !replicas.contains(&from) {
            return Err(refused(format!(
                "nodes {} and {from} are not both replicas of group {group:#x}",
                self.node
            )));
        }

        match request {
            GroupRequest::Probe => Ok(GroupReply::Probe {
                has_log: self.has_log(group).await?,
            }),
            GroupRequest::Campaign => {
                let owner = state.shard(group).map(|shard| shard.owner.0);
                let started = owner == Some(from);
                if started {
                    let opened = self.group(group, &replicas).await?;
                    opened
                        .raft
                        .trigger()
                        .elect(false)
                        .await
                        .map_err(io::Error::other)?;
                }

                Ok(GroupReply::Campaign { started })
            }
            request => {
                let opened = self.group(group, &replicas).await?;
                raft_rpc(&opened.raft, request).await
            }
        }
    }

    /// Whether this node holds a log or vote of group `group`, without opening it.
    async fn has_log(&self, group: u64) -> io::Result<bool> {
        if let Some(opened) = self.open.lock().await.get(&group) {
            return Ok(!opened.is_empty());
        }

        let mut log = self.log(group)?;
        let state = log.get_log_state().await?;
        let vote = openraft::storage::RaftLogReader::read_vote(&mut log).await?;

        Ok(state.last_log_id.is_some() || vote.is_some())
    }

    /// Group `group`, opened from its log and snapshot if it is not open yet.
    async fn group(&self, group: u64, replicas: &BTreeSet<u64>) -> io::Result<Group<C>> {
        let mut open = self.open.lock().await;
        if let Some(opened) = open.get(&group) {
            return Ok(opened.clone());
        }

        let log = self.log(group)?;
        let records = Records::with_store(log.snapshots()?)?;
        let network = Network {
            group,
            transport: Arc::clone(&self.transport),
            config: std::marker::PhantomData,
        };
        let raft = Raft::new(
            self.node,
            Arc::clone(&self.config),
            network,
            log,
            records.clone(),
        )
        .await
        .map_err(io::Error::other)?;
        tracing::debug!(group, ?replicas, "replica group opened");
        let opened = Group { raft, records };
        open.insert(group, opened.clone());

        Ok(opened)
    }

    /// The log of group `group`.
    fn log(&self, group: u64) -> io::Result<FjallLogStore<C>> {
        let log = FjallLogStore::<C>::group(self.db.clone(), group)?;
        Ok(if self.inline_io { log.inline_io() } else { log })
    }

    /// `operation`, or [`StorageError::Unavailable`] once it takes longer than the limit.
    async fn bounded<T>(
        &self,
        operation: impl Future<Output = Result<T, StorageError>>,
    ) -> Result<T, StorageError> {
        tokio::select! {
            done = operation => done,
            () = C::sleep(self.limit) => Err(StorageError::Unavailable(format!(
                "no answer from the replica group within {:?}",
                self.limit
            ))),
        }
    }

    /// The group of the shard `id` is in, led by this node, which owns the shard.
    ///
    /// Campaigns until this node leads, and asks the other replicas to campaign for it
    /// while it does not; an empty group is initialized first when a majority of its
    /// replicas hold no log of it. Waits as long as it takes: the caller bounds it.
    async fn leading(&self, id: &GrainId) -> Result<Group<C>, StorageError> {
        loop {
            let state = self.view.current();
            let (group, replicas) = self.owned(&state, id)?;
            let opened = self.group(group, &replicas).await.map_err(unavailable)?;
            if opened.leads() {
                return Ok(opened);
            }

            if opened.is_empty() && self.majority_empty(group, &replicas).await {
                let members = replicas.iter().map(|&node| (node, BasicNode::default()));
                let members: BTreeMap<u64, BasicNode> = members.collect();
                // Fails harmlessly when a concurrent call initialized it first.
                if let Err(error) = opened.raft.initialize(members).await {
                    tracing::debug!(group, %error, "replica group not initialized");
                }
            } else if let Err(error) = opened.raft.trigger().elect(false).await {
                tracing::debug!(group, %error, "replica group election not started");
            }
            if self.won(&opened).await {
                return Ok(opened);
            }

            self.ask_for_help(group, &replicas).await;
            if self.won(&opened).await {
                return Ok(opened);
            }
        }
    }

    /// The group of `id`'s shard and its replicas, if this node owns that replicated shard.
    fn owned(
        &self,
        state: &ControlState,
        id: &GrainId,
    ) -> Result<(u64, BTreeSet<u64>), StorageError> {
        let shard = state.shard_of(id).ok_or_else(|| {
            StorageError::Unavailable("the cluster is not bootstrapped".to_string())
        })?;
        if shard.owner != NodeId(self.node) {
            return Err(StorageError::Unavailable(format!(
                "node {} does not own shard {:#x}",
                self.node, shard.first
            )));
        }

        let replicas = replicas(state, shard.first).map_err(unavailable)?;
        Ok((shard.first, replicas))
    }

    /// Wait one election timeout for this node to lead `group`; whether it does.
    async fn won(&self, group: &Group<C>) -> bool {
        let timeout = Duration::from_millis(self.config.election_timeout_max);
        let wait = group.raft.wait(Some(timeout));

        wait.state(ServerState::Leader, "lead").await.is_ok()
    }

    /// Whether a majority of `replicas`, this node included, hold no log of `group`. A
    /// replica that does not answer counts as holding one.
    async fn majority_empty(&self, group: u64, replicas: &BTreeSet<u64>) -> bool {
        let others = replicas.iter().filter(|&&node| node != self.node);
        let probes = others.map(|&node| self.ask(node, group, GroupRequest::Probe));
        let answers = futures_util::future::join_all(probes).await;
        let empty = answers
            .into_iter()
            .filter(|answer| matches!(answer, Ok(GroupReply::Probe { has_log: false })))
            .count()
            .saturating_add(1);

        empty.saturating_mul(2) > replicas.len()
    }

    /// Send `request` for `group` to replica `node`, and wait for its reply for up to one
    /// election timeout: a replica that is silent must not hold up the others' answers.
    async fn ask(&self, node: u64, group: u64, request: GroupRequest) -> io::Result<GroupReply> {
        let wait = Duration::from_millis(self.config.election_timeout_max);
        tokio::select! {
            reply = self.transport.call(node, group, request) => reply,
            () = C::sleep(wait) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("replica {node} did not answer within {wait:?}"),
            )),
        }
    }

    /// Ask every other replica of `group` to campaign, so that a caught-up one leads and
    /// brings this node's log up to date.
    async fn ask_for_help(&self, group: u64, replicas: &BTreeSet<u64>) {
        let others = replicas.iter().filter(|&&node| node != self.node);
        let asks = others.map(|&node| self.ask(node, group, GroupRequest::Campaign));
        let _ = futures_util::future::join_all(asks).await;
    }

    /// Propose `op` to the group of `id` and return its outcome.
    async fn submit(&self, id: &GrainId, op: Op) -> Result<Outcome, StorageError> {
        self.bounded(async {
            let group = self.leading(id).await?;
            // A leader whose group idled holds no lease; the barrier renews it.
            barrier(&group).await?;
            let written = group.raft.client_write(op).await.map_err(unavailable)?;

            Ok(written.data)
        })
        .await
    }
}

/// How long a read, write or clear may take by default: long enough for an owner whose
/// log is behind to lead through a Helper.
pub const DEFAULT_LIMIT: Duration = Duration::from_secs(10);

/// The most entries one append carries: each holds a whole record, and an append must fit
/// in one frame of the transport.
const MAX_PAYLOAD_ENTRIES: u64 = 64;

/// `config` with what every group needs: elections, heartbeats and leader restore off, and
/// appends of at most [`MAX_PAYLOAD_ENTRIES`].
fn group_config(config: openraft::Config) -> io::Result<openraft::Config> {
    let max_payload_entries = config.max_payload_entries.min(MAX_PAYLOAD_ENTRIES);
    openraft::Config {
        max_payload_entries,
        enable_elect: false,
        enable_heartbeat: false,
        // A returning old owner must not campaign on its own.
        enable_leader_restore: Some(false),
        ..config
    }
    .validate()
    .map_err(io::Error::other)
}

/// Pass a read barrier in `group`: once it returns, this node led the group at a moment
/// after the call and has applied every write committed before it.
async fn barrier<C: ReplicaConfig>(group: &Group<C>) -> Result<(), StorageError> {
    let read = group.raft.ensure_linearizable(ReadPolicy::ReadIndex).await;
    read.map(|_| ()).map_err(unavailable)
}

/// Pass `request`, one of openraft's RPCs, to `raft`.
async fn raft_rpc<C: ReplicaConfig>(
    raft: &Raft<C, Records<C>>,
    request: GroupRequest,
) -> io::Result<GroupReply> {
    Ok(match request {
        GroupRequest::Append(rpc) => {
            let reply = raft.append_entries(decode(&rpc)?).await;
            let reply: AppendReply<C> = reply.map_err(io::Error::other)?.into();
            GroupReply::Append(encode(&reply)?)
        }
        GroupRequest::Vote(rpc) => {
            let reply = raft.vote(decode(&rpc)?).await.map_err(io::Error::other)?;
            GroupReply::Vote(encode(&reply)?)
        }
        GroupRequest::Snapshot(rpc) => {
            let request: SnapshotRequest<C> = decode(&rpc)?;
            let snapshot = openraft::alias::SnapshotOf::<C, Cursor<Vec<u8>>> {
                meta: request.meta,
                snapshot: Cursor::new(request.data),
            };
            let reply = raft.install_full_snapshot(request.vote, snapshot).await;
            GroupReply::Snapshot(encode(&reply.map_err(io::Error::other)?)?)
        }
        GroupRequest::Probe | GroupRequest::Campaign => {
            return Err(refused("not one of openraft's RPCs".to_string()));
        }
    })
}

/// The replicas of the replicated shard that starts at `group`, as Raft node ids.
fn replicas(state: &ControlState, group: u64) -> io::Result<BTreeSet<u64>> {
    let replicas = state
        .replicas(group)
        .ok_or_else(|| refused(format!("shard {group:#x} is not replicated")))?;

    Ok(replicas.iter().map(|node| node.0).collect())
}

/// An error for a request this node does not serve.
fn refused(reason: String) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, reason)
}

/// A storage error for `error`.
fn unavailable(error: impl std::fmt::Display) -> StorageError {
    StorageError::Unavailable(error.to_string())
}

impl<C: ReplicaConfig> GrainStorage for Groups<C> {
    /// The record as the group's leader holds it, past a read barrier. Only the shard's
    /// owner reads: a replica that is not would read nothing and overwrite the records.
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        Box::pin(self.bounded(async move {
            let group = self.leading(id).await?;
            barrier(&group).await?;

            Ok(group.records.read(id))
        }))
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move {
            match self
                .submit(id, Op::write(id, data, expected, epoch))
                .await?
            {
                Outcome::Written(etag) => Ok(etag),
                Outcome::Conflict { stored } => Err(StorageError::Conflict { stored }),
                other => Err(unavailable(format!("a write answered {other:?}"))),
            }
        })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            match self.submit(id, Op::clear(id, expected)).await? {
                Outcome::Cleared => Ok(()),
                Outcome::Conflict { stored } => Err(StorageError::Conflict { stored }),
                other => Err(unavailable(format!("a clear answered {other:?}"))),
            }
        })
    }
}
