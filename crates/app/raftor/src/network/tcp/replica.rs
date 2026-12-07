//! Replica groups between processes: [`TcpNetwork::replica_transport`] and the slot that
//! answers them.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use raftor_domain::BoxFuture;
use raftor_domain::control::NodeId;
use raftor_replica::GroupReply;
use raftor_replica::GroupRequest;
use raftor_replica::Transport;
use raftor_transport::TrafficKind;
use raftor_transport::security::Stream;

use super::Shared;
use super::TcpNetwork;
use crate::network::raft::ReplicaAnswer;
use crate::network::raft::ReplicaPayload;
use crate::network::raft::ReplicaService;
use crate::network::raft::RpcType;
use crate::network::raft::exchange;

/// Sends replica groups' requests over cluster traffic, on connections of their own: the
/// control plane's connection answers one frame at a time, and a group's snapshot must not
/// hold up its appends. Clones share their connections.
#[derive(Clone)]
struct TcpReplicas {
    /// Dials, and knows where each node listens.
    shared: Arc<Shared>,
    /// One idle connection per node. A request takes it out for its exchange and puts it
    /// back only when the exchange completed, so a request dropped halfway, as openraft
    /// drops one at its timeout, never leaves half a frame for the next. Requests that find
    /// no idle connection open their own.
    idle: Arc<Mutex<HashMap<u64, Box<dyn Stream>>>>,
}

impl TcpReplicas {
    /// An idle connection to node `to`, or a new one.
    async fn connection(&self, to: u64) -> io::Result<Box<dyn Stream>> {
        let idle = self
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&to);
        if let Some(stream) = idle {
            return Ok(stream);
        }

        let address = (self.shared.addresses)(NodeId(to))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "the node is unknown"))?;
        let opening = self
            .shared
            .dial(Some(NodeId(to)), &address, TrafficKind::Cluster);
        let connected = self.shared.within_setup(opening).await?;

        Ok(connected.stream)
    }

    /// Send `request` for `group` to node `to` and wait for its reply.
    async fn send(&self, to: u64, group: u64, request: GroupRequest) -> io::Result<GroupReply> {
        let mut stream = self.connection(to).await?;
        let payload: ReplicaPayload = (group, request);
        let answer: ReplicaAnswer = exchange(&mut stream, RpcType::Replica, &payload).await?;
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(to)
            .or_insert(stream);

        // A refusal of the other node's groups, not of the handshake.
        answer.map_err(io::Error::other)
    }
}

impl Transport for TcpReplicas {
    fn call(
        &self,
        to: u64,
        group: u64,
        request: GroupRequest,
    ) -> BoxFuture<'static, io::Result<GroupReply>> {
        let replicas = self.clone();
        Box::pin(async move { replicas.send(to, group, request).await })
    }
}

impl TcpNetwork {
    /// Carries replica groups' requests to the other nodes, to the address of their
    /// membership entries, as cluster traffic.
    #[must_use]
    pub fn replica_transport(&self) -> Arc<dyn Transport> {
        Arc::new(TcpReplicas {
            shared: Arc::clone(&self.shared),
            idle: Arc::default(),
        })
    }

    /// Answer replica groups' requests from other members with `service`. Set once; until
    /// then they are refused.
    pub(crate) fn serve_replicas(&self, service: ReplicaService) {
        if self.shared.replicas.set(service).is_err() {
            tracing::warn!("a TCP network serves one set of replica groups; ignored another");
        }
    }
}
