// SPDX-FileCopyrightText: Databend Labs and openraft contributors
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Ported from openraft v0.10.2, tests-turmoil/src/network.rs and network/append_reply.rs
// (https://github.com/databendlabs/openraft), by way of Raftor's simulation network: postcard
// instead of bincode, Raftor's frames and handshake, a dialer in place of a fixed socket
// type, no pre-vote RPC.

//! The control plane's Raft RPCs between processes (ADR 0009, issue #52).
//!
//! [`RaftNetwork`] opens one connection per target node through a [`Dial`], which protects
//! it and runs the handshake for cluster traffic. Each RPC is one request frame and one
//! reply frame; openraft sends them one at a time per connection. `serve_control` answers
//! them on the other side, together with membership's RPCs.
//!
//! A request frame is the RPC's code byte followed by its postcard bytes; a reply frame is
//! the postcard bytes of its result. A frame holds at most 16 MiB
//! ([`MAX_FRAME`](raftor_transport::MAX_FRAME)): the control plane's entries and
//! snapshots stay far below that, and an RPC past it fails and is logged as an error. The codes match the simulation's, which also uses 4
//! to 6 for membership.

use std::fmt;
use std::future::Future;
use std::io;
use std::io::Cursor;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;
use std::time::Duration;

use openraft::BasicNode;
use openraft::Raft;
use openraft::async_runtime::WatchReceiver as _;
use openraft::error::RPCError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::network::v2::RaftNetworkV2;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendError;
use openraft::raft::AppendResult;
use openraft::raft::ConflictHint;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::type_config::TypeConfigExt as _;
use openraft::type_config::alias::LogIdOf;
use openraft::type_config::alias::SnapshotMetaOf;
use openraft::type_config::alias::SnapshotOf;
use openraft::type_config::alias::VoteOf;
use raftor_activation::Host;
use raftor_control::ControlConfig;
use raftor_control::ControlStateMachine;
use raftor_control::RaftControlNode;
use raftor_domain::BoxFuture;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_domain::control::Versions;
use raftor_replica::GroupReply;
use raftor_replica::GroupRequest;
use raftor_transport::read_frame;
use raftor_transport::security::PeerIdentity;
use raftor_transport::security::Stream;
use raftor_transport::write_frame;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// Opens a connection to Raft node `target` at `addr`, protected and past the handshake
/// for cluster traffic, which must name `target`. It returns in bounded time, as
/// [`TcpNetwork::raft_dial`](crate::TcpNetwork::raft_dial) does, and dropping its future
/// cancels the dial.
pub type Dial =
    Arc<dyn Fn(u64, String) -> BoxFuture<'static, io::Result<Box<dyn Stream>>> + Send + Sync>;

/// The RPC a request frame carries, as its first byte.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RpcType {
    /// Replicate log entries.
    AppendEntries,
    /// Request a vote.
    Vote,
    /// Install a full snapshot.
    InstallSnapshot,
    /// Ask for the node's Cluster Id (membership).
    ClusterId,
    /// Ask the node to admit another one (membership).
    Join,
    /// Ask the node to drain another one, which is leaving (membership).
    Drain,
    /// Ask the node where it serves grain calls, when not on the port asked (membership,
    /// for split ports; members only).
    GrainAddress,
    /// Ask the node for the load on its shards since it was last asked (balancing, issue
    /// #122; members only).
    Load,
    /// Ask the node to commit the interface versions another one accepts (membership,
    /// issue #123; members only, each for itself).
    Serve,
    /// Ask the node to commit that another one restarted (placement, issue #127; members
    /// only, each for itself).
    Renew,
    /// A request between the replicas of a replicated shard's group (issue #130; members
    /// only). The sender is the peer the handshake proved, never a field of the payload.
    Replica,
    /// Ask the node to admit another one as an ephemeral member (membership, issue #169).
    /// A node of an older build refuses the code, so the joining node never becomes a
    /// full member by mistake.
    JoinEphemeral,
    /// Ask the node to commit the code digest of another one's grain type (membership,
    /// issue #197; members only, each for itself). A node of an older build refuses the
    /// code, and the asking node retries in the background until a leader of a newer build
    /// takes it; nothing else waits for the digest.
    Code,
}

impl RpcType {
    /// The byte that identifies the RPC on the wire.
    fn code(self) -> u8 {
        match self {
            Self::AppendEntries => 1,
            Self::Vote => 2,
            Self::InstallSnapshot => 3,
            Self::ClusterId => 4,
            Self::Join => 5,
            Self::Drain => 6,
            Self::GrainAddress => 7,
            Self::Load => 8,
            Self::Serve => 9,
            Self::Renew => 10,
            Self::Replica => 11,
            Self::JoinEphemeral => 12,
            Self::Code => 13,
        }
    }

    /// The RPC that `code` identifies, if any.
    fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::AppendEntries),
            2 => Some(Self::Vote),
            3 => Some(Self::InstallSnapshot),
            4 => Some(Self::ClusterId),
            5 => Some(Self::Join),
            6 => Some(Self::Drain),
            7 => Some(Self::GrainAddress),
            8 => Some(Self::Load),
            9 => Some(Self::Serve),
            10 => Some(Self::Renew),
            11 => Some(Self::Replica),
            12 => Some(Self::JoinEphemeral),
            13 => Some(Self::Code),
            _ => None,
        }
    }

    /// Whether only a member of a cluster may send it. A fresh node may only ask for the
    /// Cluster Id and to join: a wiped node keeps its id, and its vote request could carry
    /// a higher term and depose the leader (ADR 0009).
    fn needs_member(self) -> bool {
        !matches!(self, Self::ClusterId | Self::Join | Self::JoinEphemeral)
    }

    /// Whether it carries the leader's log to a follower or learner.
    fn replicates(self) -> bool {
        matches!(self, Self::AppendEntries | Self::InstallSnapshot)
    }
}

/// A full snapshot as sent over the wire.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct SnapshotRequest<C: ControlConfig> {
    /// The sender's vote.
    vote: VoteOf<C>,
    /// What the snapshot covers.
    meta: SnapshotMetaOf<C>,
    /// The snapshot's bytes.
    data: Vec<u8>,
}

/// An [`AppendResult`] in wire format, since [`AppendResult`] does not implement serde.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
enum AppendReply<C: ControlConfig> {
    /// The entries were accepted, up to this log id.
    Accepted(Option<LogIdOf<C>>),
    /// The follower's log conflicts with the request.
    Conflict {
        /// The conflicting log id of the request.
        log_id: LogIdOf<C>,
        /// Log ids the follower suggests to resume from.
        hint: Option<Vec<LogIdOf<C>>>,
    },
    /// The follower saw a higher vote.
    HigherVote(VoteOf<C>),
}

impl<C: ControlConfig> From<AppendResult<C>> for AppendReply<C> {
    fn from(result: AppendResult<C>) -> Self {
        match result {
            Ok(log_id) => Self::Accepted(log_id),
            Err(AppendError::Conflict { log_id, hint }) => Self::Conflict {
                log_id,
                hint: hint.map(|hint| hint.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl<C: ControlConfig> From<AppendReply<C>> for AppendResult<C> {
    fn from(reply: AppendReply<C>) -> Self {
        match reply {
            AppendReply::Accepted(log_id) => Ok(log_id),
            AppendReply::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendReply::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}

/// Creates a [`RaftConnection`] per target node.
pub struct RaftNetwork<C> {
    /// Opens connections.
    dial: Dial,
    /// The type configuration the connections speak.
    config: PhantomData<fn() -> C>,
}

impl<C> RaftNetwork<C> {
    /// A network whose connections `dial` opens.
    #[must_use]
    pub fn new(dial: Dial) -> Self {
        Self {
            dial,
            config: PhantomData,
        }
    }
}

impl<C> Clone for RaftNetwork<C> {
    fn clone(&self) -> Self {
        Self::new(Arc::clone(&self.dial))
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's factory is async, while connections open lazily on first use"
)]
impl<C: ControlConfig> RaftNetworkFactory<C> for RaftNetwork<C> {
    type Network = RaftConnection<C>;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        RaftConnection {
            target,
            addr: node.addr.clone(),
            dial: Arc::clone(&self.dial),
            stream: Mutex::new(None),
            config: PhantomData,
        }
    }
}

/// A lazily opened connection to one Raft node.
pub struct RaftConnection<C> {
    /// The target's Raft node id.
    target: u64,
    /// The target's `host:port`, as its membership entry names it.
    addr: String,
    /// Opens the connection.
    dial: Dial,
    /// The open stream; `None` until the first RPC and after a failed one. Behind a mutex
    /// only so the connection is `Sync`, as openraft requires; `&mut self` reaches it
    /// without locking.
    stream: Mutex<Option<Box<dyn Stream>>>,
    /// The type configuration the connection speaks.
    config: PhantomData<fn() -> C>,
}

impl<C: ControlConfig> RaftConnection<C> {
    /// The stream slot, reached through `&mut self` without locking.
    fn stream(&mut self) -> &mut Option<Box<dyn Stream>> {
        self.stream
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Send one RPC and wait for its reply, bounded by `ttl`. Any failure drops the
    /// stream, since a late reply would desynchronize the next request, and the next RPC
    /// connects anew.
    async fn call<Req, Resp>(
        &mut self,
        kind: RpcType,
        req: &Req,
        ttl: Duration,
    ) -> Result<Resp, RPCError<C>>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        // The dial runs outside `ttl`, which openraft sizes for one exchange (a fraction of
        // the heartbeat): a TLS handshake on a loaded host can take longer, and failing it
        // would drop the connection and dial again under the same budget, forever. The dial
        // is bounded on its own (see `Dial`).
        let outcome = match self.connect().await {
            Ok(()) => match C::timeout(ttl, self.exchange(kind, req)).await {
                Ok(outcome) => outcome,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("{kind:?} timed out after {ttl:?}"),
                )),
            },
            Err(error) => Err(error),
        };

        outcome.map_err(|e| {
            // A timeout lands here too: the stream may hold half a frame, so it goes.
            *self.stream() = None;
            if e.kind() == io::ErrorKind::InvalidInput {
                tracing::error!(error = %e, ?kind, "a Raft RPC does not fit in a frame");
            }
            unreachable::<C>(&e)
        })
    }

    /// Open the connection, unless one is open.
    async fn connect(&mut self) -> io::Result<()> {
        if self.stream().is_none() {
            let stream = (self.dial)(self.target, self.addr.clone()).await?;
            *self.stream() = Some(stream);
        }

        Ok(())
    }

    /// Send one RPC on the open connection and read the reply.
    async fn exchange<Req: Serialize + Sync, Resp: DeserializeOwned>(
        &mut self,
        kind: RpcType,
        req: &Req,
    ) -> io::Result<Resp> {
        let stream = self
            .stream()
            .as_mut()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?;

        exchange(stream, kind, req).await
    }
}

impl<C: ControlConfig> RaftNetworkV2<C> for RaftConnection<C> {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        option: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        let reply: AppendReply<C> = self
            .call(RpcType::AppendEntries, &rpc, option.soft_ttl())
            .await?;
        Ok(reply.into())
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        option: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call(RpcType::Vote, &rpc, option.soft_ttl()).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, Cursor<Vec<u8>>>,
        _cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let req = SnapshotRequest::<C> {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        self.call(RpcType::InstallSnapshot, &req, option.soft_ttl())
            .await
            .map_err(|e| match e {
                RPCError::Unreachable(u) => StreamingError::Unreachable(u),
                RPCError::Network(n) => StreamingError::Network(n),
                RPCError::Timeout(t) => StreamingError::Timeout(t),
                RPCError::RemoteError(r) => StreamingError::Unreachable(Unreachable::new(&r)),
            })
    }
}

/// Send the RPC `kind` with `req` on `stream` as one frame, and read its reply frame.
///
/// # Errors
///
/// Fails when the stream breaks or ends, or a payload does not encode or decode.
pub(crate) async fn exchange<S, Req, Resp>(
    stream: &mut S,
    kind: RpcType,
    req: &Req,
) -> io::Result<Resp>
where
    S: Stream,
    Req: Serialize + Sync,
    Resp: DeserializeOwned,
{
    let frame = postcard::to_extend(req, vec![kind.code()]).map_err(invalid_data)?;
    write_frame(stream, &frame).await?;

    let reply = read_frame(stream)
        .await?
        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    postcard::from_bytes(&reply).map_err(invalid_data)
}

/// Answers a replica group's request from another member: the sender's node id, the group
/// and the request. Set once the node runs its groups.
pub(crate) type ReplicaService =
    Arc<dyn Fn(u64, u64, GroupRequest) -> BoxFuture<'static, io::Result<GroupReply>> + Send + Sync>;

/// The payload of [`RpcType::Replica`]: the group, named by its shard's first hash, and the
/// request.
pub(crate) type ReplicaPayload = (u64, GroupRequest);

/// The reply to [`RpcType::Replica`]: the group's reply, or why the node refused or failed.
/// A refusal is an answer, so the connection stays open.
pub(crate) type ReplicaAnswer = Result<GroupReply, String>;

/// The payload of [`RpcType::Serve`]: the node, an interface and the versions it accepts.
pub(crate) type ServePayload = (u64, InterfaceId, Versions);

/// The payload of [`RpcType::Code`]: the node, a grain type and the digest of its code.
pub(crate) type CodePayload = (u64, GrainTypeId, Option<CodeDigest>);

/// Who is on the other end of a connection for cluster traffic, as its handshake said.
#[derive(Clone, Debug)]
pub(crate) struct ClusterPeer {
    /// The node id it stated.
    pub(crate) node: NodeId,
    /// Whether it stated a Cluster Id, which it does once it belongs to a cluster.
    pub(crate) stated_cluster: bool,
    /// Who its certificate proves it to be, if Raftor runs TLS.
    pub(crate) identity: PeerIdentity,
}

/// Answer the control plane's RPCs arriving on `stream` from `peer` with `control` until
/// the peer closes it: Raft's, and membership's. A peer that is not [`admitted`] may only
/// ask for the Cluster Id and to join, and only for itself. With `single_node`, the node's
/// grain storage keeps state on it only, and every join is refused (ADR 0007).
///
/// # Errors
///
/// Fails when the stream breaks, a frame does not decode, Raft stops, a peer that is not
/// admitted sends an RPC only members may send, a `Join` or `Drain` does not speak for
/// the peer itself (see `speaks_for_itself`), or a join reaches a `single_node` node.
pub(crate) async fn serve_control<C, S>(
    mut stream: S,
    control: Arc<RaftControlNode<C>>,
    peer: ClusterPeer,
    grain_address: Option<String>,
    host: Option<Weak<Host>>,
    replicas: Option<ReplicaService>,
    single_node: bool,
) -> io::Result<()>
where
    C: ControlConfig,
    S: Stream,
{
    while let Some(frame) = read_frame(&mut stream).await? {
        let (&code, payload) = frame
            .split_first()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "an empty RPC frame"))?;
        let kind = RpcType::from_code(code).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, format!("unknown RPC {code}"))
        })?;
        // Checked on every frame: membership changes while a connection lasts.
        if kind.needs_member() && !admitted(&control, &peer, kind) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("node {} outside the cluster sent {kind:?}", peer.node.0),
            ));
        }

        let reply = match kind {
            RpcType::ClusterId
            | RpcType::Join
            | RpcType::JoinEphemeral
            | RpcType::Drain
            | RpcType::Serve
            | RpcType::Code
            | RpcType::Renew => {
                speaks_for_itself(&control, &peer, kind, payload)?;
                if single_node && matches!(kind, RpcType::Join | RpcType::JoinEphemeral) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "this node's grain storage keeps state on it only; it admits no \
                         other member (ADR 0007)",
                    ));
                }
                answer_membership(&*control, kind, payload).await?
            }
            RpcType::AppendEntries | RpcType::Vote | RpcType::InstallSnapshot => {
                answer_raft(control.raft(), kind, payload).await?
            }
            RpcType::GrainAddress => postcard::to_allocvec(&grain_address).map_err(invalid_data)?,
            RpcType::Load => {
                let calls = host
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .map_or_else(Vec::new, |host| host.take_calls());
                let load = control.current().load_per_shard(calls);
                postcard::to_allocvec(&load).map_err(invalid_data)?
            }
            RpcType::Replica => {
                let answer = answer_replica(replicas.as_ref(), &peer, payload).await?;
                postcard::to_allocvec(&answer).map_err(invalid_data)?
            }
        };
        write_frame(&mut stream, &reply).await?;
    }

    Ok(())
}

/// The answer to a replica group's request from `peer` with `payload`.
///
/// # Errors
///
/// Fails only when the payload does not decode; a refusal is an answer.
async fn answer_replica(
    replicas: Option<&ReplicaService>,
    peer: &ClusterPeer,
    payload: &[u8],
) -> io::Result<ReplicaAnswer> {
    let (group, request): ReplicaPayload = postcard::from_bytes(payload).map_err(invalid_data)?;
    let Some(replicas) = replicas else {
        return Ok(Err("this node runs no replica groups".to_string()));
    };

    Ok(replicas(peer.node.0, group, request)
        .await
        .map_err(|error| error.to_string()))
}

/// Whether `peer` may send `kind`, an RPC that only members may send.
///
/// The peer must state a Cluster Id. A stated id alone proves nothing: a node outside the
/// cluster can ask for the id and repeat it. A wiped node keeps its node id but states no
/// Cluster Id, so it stays out until it joins again. Its vote could otherwise carry a
/// higher term and depose the leader.
///
/// The peer must also be in this node's Raft membership, as voter or learner, and its
/// certificate must name the host of its membership entry (issue #97). There is
/// one exception, for replication only (`AppendEntries`, `InstallSnapshot`). A node that
/// is not in its own membership accepts replication from any peer that states an id. Such
/// a node is fresh, or a new learner. A new learner can apply the bootstrap long before
/// the entry that adds its current leader to the membership, and it must accept that
/// leader in the meantime. It does not accept a vote: a higher term from a stranger
/// would make it refuse its leader.
fn admitted<C: ControlConfig>(
    control: &RaftControlNode<C>,
    peer: &ClusterPeer,
    kind: RpcType,
) -> bool {
    if !peer.stated_cluster {
        return false;
    }

    let watch = control.raft().metrics();
    let metrics = watch.borrow_watched();
    let membership = metrics.membership_config.membership();
    match membership.get_node(&peer.node.0) {
        Some(entry) => proves(peer, &entry.addr),
        None => kind.replicates() && membership.get_node(&control.id().0).is_none(),
    }
}

/// The address in the Raft membership entry of `node`, if it has one.
fn entry_address<C: ControlConfig>(control: &RaftControlNode<C>, node: NodeId) -> Option<String> {
    let watch = control.raft().metrics();
    let metrics = watch.borrow_watched();
    let membership = metrics.membership_config.membership();
    membership.get_node(&node.0).map(|entry| entry.addr.clone())
}

/// Whether `peer` proves that it is the node at `address`: its certificate names the
/// host (ADR 0009, issue #97). A refusal is logged: it means a peer that claims another
/// node's id, or a certificate without the node's name.
fn proves(peer: &ClusterPeer, address: &str) -> bool {
    let proven = peer.identity.covers(address);
    if !proven {
        tracing::warn!(
            node = peer.node.0,
            address,
            "refused a peer whose certificate does not name its node's host"
        );
    }

    proven
}

/// Check that a membership RPC from `peer` speaks for the peer itself. A `Join` names the
/// peer's own id, and the peer's certificate names the host of the node's membership
/// entry, or of the address it joins with if it has none. A `Drain` names the peer's own
/// id.
///
/// # Errors
///
/// [`io::ErrorKind::PermissionDenied`] when the RPC speaks for another node; an
/// [`io::ErrorKind::InvalidData`] error when the payload does not decode.
fn speaks_for_itself<C: ControlConfig>(
    control: &RaftControlNode<C>,
    peer: &ClusterPeer,
    kind: RpcType,
    payload: &[u8],
) -> io::Result<()> {
    let (node, address) = match kind {
        RpcType::Join | RpcType::JoinEphemeral => {
            let (node, addr): (u64, String) =
                postcard::from_bytes(payload).map_err(invalid_data)?;
            let address = entry_address(control, NodeId(node)).unwrap_or(addr);
            (NodeId(node), Some(address))
        }
        RpcType::Drain => {
            let node: u64 = postcard::from_bytes(payload).map_err(invalid_data)?;
            (NodeId(node), None)
        }
        RpcType::Serve => {
            let (node, _, _): ServePayload = postcard::from_bytes(payload).map_err(invalid_data)?;
            (NodeId(node), None)
        }
        RpcType::Renew => {
            let (node, _): (u64, u64) = postcard::from_bytes(payload).map_err(invalid_data)?;
            (NodeId(node), None)
        }
        RpcType::Code => {
            let (node, _, _): CodePayload = postcard::from_bytes(payload).map_err(invalid_data)?;
            (NodeId(node), None)
        }
        _ => return Ok(()),
    };

    let denied = |reason: String| Err(io::Error::new(io::ErrorKind::PermissionDenied, reason));
    if node != peer.node {
        return denied(format!("node {} spoke for node {}", peer.node.0, node.0));
    }

    if address.is_some_and(|address| !proves(peer, &address)) {
        return denied(format!(
            "node {}'s certificate does not name its host",
            node.0
        ));
    }

    Ok(())
}

/// The reply frame to the Raft RPC `kind` with `payload`.
async fn answer_raft<C>(
    raft: &Raft<C, ControlStateMachine<C>>,
    kind: RpcType,
    payload: &[u8],
) -> io::Result<Vec<u8>>
where
    C: ControlConfig,
{
    let reply = match kind {
        RpcType::AppendEntries => {
            let req = postcard::from_bytes(payload).map_err(invalid_data)?;
            let result = raft.append_entries(req).await.map_err(io::Error::other)?;
            postcard::to_allocvec(&AppendReply::<C>::from(result))
        }
        RpcType::Vote => {
            let req = postcard::from_bytes(payload).map_err(invalid_data)?;
            postcard::to_allocvec(&raft.vote(req).await.map_err(io::Error::other)?)
        }
        RpcType::InstallSnapshot => {
            let req: SnapshotRequest<C> = postcard::from_bytes(payload).map_err(invalid_data)?;
            let snapshot = SnapshotOf::<C, Cursor<Vec<u8>>> {
                meta: req.meta,
                snapshot: Cursor::new(req.data),
            };
            let response = raft
                .install_full_snapshot(req.vote, snapshot)
                .await
                .map_err(io::Error::other)?;
            postcard::to_allocvec(&response)
        }
        RpcType::ClusterId
        | RpcType::Join
        | RpcType::JoinEphemeral
        | RpcType::Drain
        | RpcType::GrainAddress
        | RpcType::Load
        | RpcType::Serve
        | RpcType::Code
        | RpcType::Renew
        | RpcType::Replica => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{kind:?} is no Raft RPC"),
            ));
        }
    };

    reply.map_err(invalid_data)
}

/// The reply frame to the membership RPC `kind` with `payload`.
async fn answer_membership(
    control: &dyn ControlNode,
    kind: RpcType,
    payload: &[u8],
) -> io::Result<Vec<u8>> {
    let reply = match kind {
        RpcType::ClusterId => postcard::to_allocvec(&control.current().cluster_id()),
        RpcType::Join | RpcType::JoinEphemeral => {
            let (node, addr): (u64, String) =
                postcard::from_bytes(payload).map_err(invalid_data)?;
            let ephemeral = matches!(kind, RpcType::JoinEphemeral);
            postcard::to_allocvec(&control.admit(NodeId(node), addr, ephemeral).await?)
        }
        RpcType::Drain => {
            let node: u64 = postcard::from_bytes(payload).map_err(invalid_data)?;
            postcard::to_allocvec(&control.drain(NodeId(node)).await?)
        }
        RpcType::Serve => {
            let (node, interface, versions): ServePayload =
                postcard::from_bytes(payload).map_err(invalid_data)?;
            postcard::to_allocvec(&control.serve(NodeId(node), interface, versions).await?)
        }
        RpcType::Code => {
            let (node, grain_type, digest): CodePayload =
                postcard::from_bytes(payload).map_err(invalid_data)?;
            postcard::to_allocvec(&control.code(NodeId(node), grain_type, digest).await?)
        }
        RpcType::Renew => {
            let (node, incarnation): (u64, u64) =
                postcard::from_bytes(payload).map_err(invalid_data)?;
            postcard::to_allocvec(&control.renew(NodeId(node), incarnation).await?)
        }
        RpcType::AppendEntries
        | RpcType::Vote
        | RpcType::InstallSnapshot
        | RpcType::GrainAddress
        | RpcType::Load
        | RpcType::Replica => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{kind:?} is no membership RPC"),
            ));
        }
    };

    reply.map_err(invalid_data)
}

/// An RPC error that tells openraft the target cannot be reached for now.
fn unreachable<C: ControlConfig>(e: &(impl std::error::Error + 'static)) -> RPCError<C> {
    RPCError::Unreachable(Unreachable::new(e))
}

/// An I/O error for bytes that do not decode or encode.
fn invalid_data(e: impl fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

#[cfg(test)]
mod tests {
    //! The RPC payloads that the live tests do not reach survive postcard.

    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use openraft::Membership;
    use openraft::StoredMembership;
    use openraft::type_config::alias::LogIdOf;
    use raftor_domain::control::Command;
    use raftor_domain::control::Rejection;

    use super::*;

    openraft::declare_raft_types!(
        /// The control plane's types on tokio.
        TypeConfig:
            D = Command,
            R = Result<(), Rejection>,
            Node = BasicNode,
    );

    /// A snapshot request with a membership of three nodes round-trips.
    #[test]
    fn snapshot_requests_round_trip() {
        let voters: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        let nodes: BTreeMap<u64, BasicNode> = voters
            .iter()
            .map(|&id| (id, BasicNode::new(format!("node-{id}:9000"))))
            .collect();
        let membership = Membership::new(vec![voters], nodes).unwrap();
        let leader = openraft::impls::leader_id_adv::LeaderId {
            term: 2,
            node_id: 1,
        };
        let log_id = LogIdOf::<TypeConfig>::new(leader, 7);
        let request = SnapshotRequest::<TypeConfig> {
            vote: openraft::Vote::new_committed(2, 1),
            meta: SnapshotMetaOf::<TypeConfig> {
                last_log_id: Some(log_id),
                last_membership: StoredMembership::new(Some(log_id), membership),
            },
            data: vec![1, 2, 3],
        };

        let bytes = postcard::to_allocvec(&request).unwrap();
        let back: SnapshotRequest<TypeConfig> = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(back.vote, request.vote);
        assert_eq!(back.meta, request.meta);
        assert_eq!(back.data, request.data);
    }
}
