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

use openraft::error::RPCError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::network::v2::RaftNetworkV2;
use openraft::raft::AppendError;
use openraft::raft::ConflictHint;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use turmoil::net::TcpStream;

use crate::typ::{
    AppendEntriesRequest, AppendResult, LogId, NodeId, Raft, Snapshot, SnapshotData, SnapshotMeta,
    SnapshotResponse, TypeConfig, Vote, VoteRequest, VoteResponse,
};

/// The port every node listens on.
pub const PORT: u16 = 9000;

/// The turmoil host name of a node.
#[must_use]
pub fn host_name(id: NodeId) -> String {
    format!("node-{id}")
}

#[derive(Debug, Clone, Copy)]
#[repr(u8)]
enum RpcType {
    AppendEntries = 1,
    Vote = 2,
    InstallSnapshot = 3,
}

/// A full snapshot as sent over the wire.
#[derive(Serialize, Deserialize)]
struct SnapshotRequest {
    vote: Vote,
    meta: SnapshotMeta,
    data: Vec<u8>,
}

/// An [`AppendResult`] in wire format, since [`AppendResult`] does not implement serde.
#[derive(Serialize, Deserialize)]
enum AppendReply {
    Accepted(Option<LogId>),
    Conflict {
        log_id: LogId,
        hint: Option<Vec<LogId>>,
    },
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

fn unreachable(e: &(impl std::error::Error + 'static)) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(e))
}

fn invalid_data(e: serde_json::Error) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, e)
}

/// Creates a [`Connection`] per target node.
#[derive(Clone)]
pub struct Network;

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Connection;

    async fn new_client(&mut self, target: NodeId, _node: &()) -> Self::Network {
        Connection {
            addr: format!("{}:{PORT}", host_name(target)),
            stream: None,
        }
    }
}

/// A lazily opened connection to one node.
pub struct Connection {
    addr: String,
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

    async fn send<Resp>(&mut self, kind: RpcType, payload: &[u8]) -> io::Result<Resp>
    where
        Resp: for<'de> Deserialize<'de>,
    {
        let stream = match &mut self.stream {
            Some(stream) => stream,
            None => self.stream.insert(TcpStream::connect(&self.addr).await?),
        };
        stream.write_u8(kind as u8).await?;
        stream.write_u32(payload.len() as u32).await?;
        stream.write_all(payload).await?;

        let len = stream.read_u32().await?;
        let mut buf = vec![0u8; len as usize];
        stream.read_exact(&mut buf).await?;
        serde_json::from_slice(&buf).map_err(invalid_data)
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

/// Serve RPCs from one connection until the peer closes it.
pub async fn serve(raft: Arc<Raft>, mut stream: TcpStream) -> io::Result<()> {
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
        let len = stream.read_u32().await?;
        let mut payload = vec![0u8; len as usize];
        stream.read_exact(&mut payload).await?;

        let reply = match kind {
            k if k == RpcType::AppendEntries as u8 => {
                let req = serde_json::from_slice(&payload).map_err(invalid_data)?;
                let result = raft.append_entries(req).await.map_err(io::Error::other)?;
                serde_json::to_vec(&AppendReply::from(result))
            }
            k if k == RpcType::Vote as u8 => {
                let req = serde_json::from_slice(&payload).map_err(invalid_data)?;
                serde_json::to_vec(&raft.vote(req).await.map_err(io::Error::other)?)
            }
            k if k == RpcType::InstallSnapshot as u8 => {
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
            other => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    format!("unknown RPC type {other}"),
                ));
            }
        }
        .map_err(invalid_data)?;

        stream.write_u32(reply.len() as u32).await?;
        stream.write_all(&reply).await?;
    }
}
