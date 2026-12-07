// SPDX-FileCopyrightText: Databend Labs and openraft contributors
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Ported from openraft v0.10.2, tests-turmoil/src/network.rs and network/append_reply.rs
// (https://github.com/databendlabs/openraft): JSON instead of bincode, addresses derived from
// node ids, no pre-vote RPC.

//! An openraft network over turmoil's simulated TCP.

use std::future::Future;
use std::io;
use std::io::Cursor;
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::error::RPCError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::network::v2::RaftNetworkV2;
use openraft::raft::AppendError;
use openraft::raft::ConflictHint;
use raftor_control::RaftControlNode;
use raftor_domain::BoxFuture;
use raftor_domain::Uuid;
use raftor_domain::control::Admission;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId as DomainNodeId;
use raftor_membership::PeerClient;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use turmoil::net::TcpStream;

use crate::typ::{
    AppendEntriesRequest, AppendResult, LogId, NodeId, Snapshot, SnapshotData, SnapshotMeta,
    SnapshotResponse, TypeConfig, Vote, VoteRequest, VoteResponse,
};

/// The port every node listens on.
pub const PORT: u16 = 9000;

/// The largest frame either side sends or accepts, in bytes. The simulated cluster's RPCs,
/// snapshots included, stay far below it; a larger length means a broken peer, which then
/// fails with `InvalidData` instead of exhausting memory.
const MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024;

/// The turmoil host name of a node.
#[must_use]
pub fn host_name(id: NodeId) -> String {
    format!("node-{id}")
}

/// The RPC a frame carries, sent as its first byte.
#[derive(Debug, Clone, Copy)]
enum RpcType {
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
            _ => None,
        }
    }
}

/// A full snapshot as sent over the wire.
#[derive(Serialize, Deserialize)]
struct SnapshotRequest {
    /// The sender's vote.
    vote: Vote,
    /// What the snapshot covers.
    meta: SnapshotMeta,
    /// The snapshot's bytes.
    data: Vec<u8>,
}

/// A request to admit `node`, reachable at `addr`.
#[derive(Serialize, Deserialize)]
struct JoinRequest {
    /// The joining node's id.
    node: u64,
    /// Its address.
    addr: String,
    /// Whether it joins as an ephemeral member.
    #[serde(default)]
    ephemeral: bool,
}

/// The control-plane node every host runs.
pub type ControlNode = RaftControlNode<TypeConfig>;

/// Send one membership RPC to `addr` on a fresh connection and read its reply, within one
/// second.
async fn request<Req, Resp>(addr: &str, kind: RpcType, req: &Req) -> io::Result<Resp>
where
    Req: Serialize,
    Resp: for<'de> Deserialize<'de>,
{
    let exchange = async {
        let mut stream = TcpStream::connect(addr).await?;
        stream.write_u8(kind.code()).await?;
        write_frame(&mut stream, &serde_json::to_vec(req).map_err(invalid_data)?).await?;
        let reply = read_frame(&mut stream).await?;
        serde_json::from_slice(&reply).map_err(invalid_data)
    };
    tokio::time::timeout(Duration::from_secs(1), exchange)
        .await
        .map_err(|_| io::Error::new(ErrorKind::TimedOut, format!("{kind:?} to {addr} timed out")))?
}

/// The reply to a membership RPC (`ClusterId`, `Join` or `Drain`) with `payload`.
///
/// # Errors
///
/// Fails when the payload does not decode or the control node fails; any other RPC type
/// is a bug in the caller and fails as invalid data.
async fn membership(
    node: &ControlNode,
    kind: RpcType,
    payload: &[u8],
) -> io::Result<serde_json::Result<Vec<u8>>> {
    Ok(match kind {
        RpcType::ClusterId => serde_json::to_vec(&node.current().cluster_id()),
        RpcType::Join => {
            let req: JoinRequest = serde_json::from_slice(payload).map_err(invalid_data)?;
            serde_json::to_vec(
                &node
                    .admit(DomainNodeId(req.node), req.addr, req.ephemeral)
                    .await?,
            )
        }
        RpcType::Drain => {
            let leaving: u64 = serde_json::from_slice(payload).map_err(invalid_data)?;
            serde_json::to_vec(&node.drain(DomainNodeId(leaving)).await?)
        }
        other => {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("{other:?} is not a membership RPC"),
            ));
        }
    })
}

/// [`PeerClient`] over turmoil TCP, one connection per request.
pub struct TcpPeers;

impl PeerClient for TcpPeers {
    fn cluster_id<'a>(&'a self, peer: &'a str) -> BoxFuture<'a, io::Result<Option<Uuid>>> {
        Box::pin(request(peer, RpcType::ClusterId, &()))
    }

    fn join<'a>(
        &'a self,
        peer: &'a str,
        node: DomainNodeId,
        addr: &'a str,
        ephemeral: bool,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        let req = JoinRequest {
            node: node.0,
            addr: addr.to_owned(),
            ephemeral,
        };
        Box::pin(async move { request(peer, RpcType::Join, &req).await })
    }

    fn drain<'a>(
        &'a self,
        peer: &'a str,
        node: DomainNodeId,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move { request(peer, RpcType::Drain, &node.0).await })
    }
}

/// An [`AppendResult`] in wire format, since [`AppendResult`] does not implement serde.
#[derive(Serialize, Deserialize)]
enum AppendReply {
    /// The entries were accepted, up to this log id.
    Accepted(Option<LogId>),
    /// The follower's log conflicts with the request.
    Conflict {
        /// The conflicting log id of the request.
        log_id: LogId,
        /// Log ids the follower suggests to resume from.
        hint: Option<Vec<LogId>>,
    },
    /// The follower saw a higher vote.
    HigherVote(Vote),
}

impl From<AppendResult> for AppendReply {
    fn from(result: AppendResult) -> Self {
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

impl From<AppendReply> for AppendResult {
    fn from(reply: AppendReply) -> Self {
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

/// An RPC error that tells openraft the target cannot be reached for now.
fn unreachable(e: &(impl std::error::Error + 'static)) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(e))
}

/// An I/O error for a frame that does not decode.
fn invalid_data(e: serde_json::Error) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, e)
}

/// Creates a [`Connection`] per target node.
#[derive(Clone)]
pub struct Network;

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's factory is async, while connections open lazily on first use"
)]
impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Connection;

    async fn new_client(&mut self, _target: NodeId, node: &BasicNode) -> Self::Network {
        Connection {
            addr: node.addr.clone(),
            stream: None,
        }
    }
}

/// A lazily opened connection to one node.
pub struct Connection {
    /// The target's `host:port`.
    addr: String,
    /// The open stream; `None` until the first RPC and after a failed one.
    stream: Option<TcpStream>,
}

impl Connection {
    /// Send one RPC and wait for its reply, bounded by `ttl`.
    ///
    /// The deadline matters for liveness: turmoil TCP does not retransmit, so a partition can
    /// swallow a reply while the connection stays open.
    async fn call<Req, Resp>(
        &mut self,
        kind: RpcType,
        req: &Req,
        ttl: Duration,
    ) -> Result<Resp, RPCError<TypeConfig>>
    where
        Req: Serialize,
        Resp: for<'de> Deserialize<'de>,
    {
        let payload = serde_json::to_vec(req).map_err(|e| unreachable(&e))?;
        match tokio::time::timeout(ttl, self.send(kind, &payload)).await {
            Ok(Ok(resp)) => Ok(resp),
            Ok(Err(e)) => {
                self.stream = None;
                Err(unreachable(&e))
            }
            Err(_) => {
                // A late reply would desynchronize the framing of the next request.
                self.stream = None;
                let e = io::Error::new(
                    ErrorKind::TimedOut,
                    format!("{kind:?} timed out after {ttl:?}"),
                );
                Err(unreachable(&e))
            }
        }
    }

    /// Write one request frame, opening the connection if needed, and read the reply.
    async fn send<Resp>(&mut self, kind: RpcType, payload: &[u8]) -> io::Result<Resp>
    where
        Resp: for<'de> Deserialize<'de>,
    {
        let stream = match &mut self.stream {
            Some(stream) => stream,
            None => self.stream.insert(TcpStream::connect(&self.addr).await?),
        };
        stream.write_u8(kind.code()).await?;
        write_frame(stream, payload).await?;

        let reply = read_frame(stream).await?;
        serde_json::from_slice(&reply).map_err(invalid_data)
    }
}

impl RaftNetworkV2<TypeConfig> for Connection {
    type SnapshotData = SnapshotData;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest,
        option: RPCOption,
    ) -> Result<AppendResult, RPCError<TypeConfig>> {
        let reply: AppendReply = self
            .call(RpcType::AppendEntries, &rpc, option.soft_ttl())
            .await?;
        Ok(reply.into())
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest,
        option: RPCOption,
    ) -> Result<VoteResponse, RPCError<TypeConfig>> {
        self.call(RpcType::Vote, &rpc, option.soft_ttl()).await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        _cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse, StreamingError<TypeConfig>> {
        let req = SnapshotRequest {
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

/// Write `bytes` as one frame: a big-endian `u32` length, then the bytes.
async fn write_frame(stream: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .ok()
        .filter(|&len| len <= MAX_FRAME_BYTES)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "frame exceeds MAX_FRAME_BYTES"))?;
    stream.write_u32(len).await?;
    stream.write_all(bytes).await
}

/// Read one frame written by [`write_frame`], refusing lengths over [`MAX_FRAME_BYTES`]
/// before it allocates.
async fn read_frame(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let len = stream.read_u32().await?;
    if len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("frame of {len} bytes exceeds MAX_FRAME_BYTES"),
        ));
    }
    let len = usize::try_from(len)
        .map_err(|_| io::Error::new(ErrorKind::InvalidData, "frame exceeds the address space"))?;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    Ok(buf)
}

/// Serve RPCs from one connection until the peer closes it: Raft's, and membership's for
/// `node`.
///
/// # Errors
///
/// Fails when the stream breaks, a frame does not decode, or Raft rejects a request.
pub async fn serve(node: Arc<ControlNode>, mut stream: TcpStream) -> io::Result<()> {
    let raft = node.raft();
    loop {
        let kind = match stream.read_u8().await {
            Ok(kind) => kind,
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                ) =>
            {
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let payload = read_frame(&mut stream).await?;

        let reply = match RpcType::from_code(kind) {
            Some(RpcType::AppendEntries) => {
                let req = serde_json::from_slice(&payload).map_err(invalid_data)?;
                let result = raft.append_entries(req).await.map_err(io::Error::other)?;
                serde_json::to_vec(&AppendReply::from(result))
            }
            Some(RpcType::Vote) => {
                let req = serde_json::from_slice(&payload).map_err(invalid_data)?;
                serde_json::to_vec(&raft.vote(req).await.map_err(io::Error::other)?)
            }
            Some(RpcType::InstallSnapshot) => {
                let req: SnapshotRequest =
                    serde_json::from_slice(&payload).map_err(invalid_data)?;
                let snapshot = Snapshot {
                    meta: req.meta,
                    snapshot: Cursor::new(req.data),
                };
                serde_json::to_vec(
                    &raft
                        .install_full_snapshot(req.vote, snapshot)
                        .await
                        .map_err(io::Error::other)?,
                )
            }
            Some(kind @ (RpcType::ClusterId | RpcType::Join | RpcType::Drain)) => {
                membership(&node, kind, &payload).await?
            }
            None => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("unknown RPC type {kind}"),
                ));
            }
        }
        .map_err(invalid_data)?;

        write_frame(&mut stream, &reply).await?;
    }
}
