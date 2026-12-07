//! openraft's network for one group, over a [`Transport`] shared by every group of a node.

use std::future::Future;
use std::io;
use std::io::Cursor;
use std::marker::PhantomData;
use std::sync::Arc;

use openraft::BasicNode;
use openraft::alias::SnapshotOf;
use openraft::alias::VoteOf;
use openraft::error::RPCError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::network::v2::RaftNetworkV2;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendResult;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use openraft::type_config::TypeConfigExt as _;
use raftor_domain::BoxFuture;

use crate::records::ReplicaConfig;
use crate::rpc::AppendReply;
use crate::rpc::GroupReply;
use crate::rpc::GroupRequest;
use crate::rpc::SnapshotRequest;
use crate::rpc::decode;
use crate::rpc::encode;

/// Carries a node's group requests to other nodes. The node's side calls
/// [`Groups::handle`](crate::Groups::handle) with what arrives.
pub trait Transport: Send + Sync + 'static {
    /// Send `request` to the replica of group `group` on node `to`, and return its reply.
    ///
    /// # Errors
    ///
    /// Fails when `to` cannot be reached or refuses the request.
    fn call(
        &self,
        to: u64,
        group: u64,
        request: GroupRequest,
    ) -> BoxFuture<'static, io::Result<GroupReply>>;
}

/// Creates a [`Connection`] to each replica of one group.
pub(crate) struct Network<C: ReplicaConfig> {
    /// The group, named by its shard's first hash.
    pub(crate) group: u64,
    /// Binds the network to one type configuration.
    pub(crate) config: PhantomData<C>,
    /// How requests leave the node.
    pub(crate) transport: Arc<dyn Transport>,
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's factory is async, while a connection is only a target"
)]
impl<C: ReplicaConfig> RaftNetworkFactory<C> for Network<C> {
    type Network = Connection<C>;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        Connection {
            target,
            group: self.group,
            transport: Arc::clone(&self.transport),
            config: PhantomData,
        }
    }
}

/// The way to one replica of one group.
pub(crate) struct Connection<C: ReplicaConfig> {
    /// The replica's node.
    target: u64,
    /// The group.
    group: u64,
    /// How requests leave the node.
    transport: Arc<dyn Transport>,
    /// Binds the connection to one type configuration.
    config: PhantomData<C>,
}

impl<C: ReplicaConfig> Connection<C> {
    /// Send `request`, within openraft's soft deadline `option`.
    async fn call(
        &self,
        request: GroupRequest,
        option: &RPCOption,
    ) -> Result<GroupReply, Unreachable<C>> {
        let reply = self.transport.call(self.target, self.group, request);
        let reply = tokio::select! {
            reply = reply => reply,
            () = C::sleep(option.soft_ttl()) => {
                Err(io::Error::from(io::ErrorKind::TimedOut))
            }
        };

        reply.map_err(|error| Unreachable::new(&error))
    }
}

/// An unexpected reply to a request: a bug on the other side.
fn mismatch<C: ReplicaConfig>() -> Unreachable<C> {
    Unreachable::new(&io::Error::new(
        io::ErrorKind::InvalidData,
        "a reply of the wrong kind",
    ))
}

impl<C: ReplicaConfig> RaftNetworkV2<C> for Connection<C> {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        option: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        let request = GroupRequest::Append(encode(&rpc).map_err(|e| Unreachable::new(&e))?);
        match self.call(request, &option).await? {
            GroupReply::Append(reply) => {
                let reply: AppendReply<C> = decode(&reply).map_err(|e| Unreachable::new(&e))?;
                Ok(reply.into())
            }
            _ => Err(mismatch().into()),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        option: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        let request = GroupRequest::Vote(encode(&rpc).map_err(|e| Unreachable::new(&e))?);
        match self.call(request, &option).await? {
            GroupReply::Vote(reply) => Ok(decode(&reply).map_err(|e| Unreachable::new(&e))?),
            _ => Err(mismatch().into()),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, Cursor<Vec<u8>>>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let request = SnapshotRequest::<C> {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        let request = encode(&request).map_err(|e| Unreachable::new(&e))?;
        // openraft closes the replication stream, for example when this node stops
        // leading: the transfer stops with it.
        let reply = tokio::select! {
            reply = self.call(GroupRequest::Snapshot(request), &option) => reply?,
            closed = cancel => return Err(StreamingError::Closed(closed)),
        };
        match reply {
            GroupReply::Snapshot(reply) => Ok(decode(&reply).map_err(|e| Unreachable::new(&e))?),
            _ => Err(StreamingError::Unreachable(mismatch())),
        }
    }
}
