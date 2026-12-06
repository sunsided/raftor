//! Membership RPCs to peers known only by address: the calling side of `ClusterId`,
//! `Join` and `Drain` ([`PeerClient`]), each on a connection of its own.

use std::io;

use raftor_domain::BoxFuture;
use raftor_domain::Uuid;
use raftor_domain::control::Admission;
use raftor_domain::control::NodeId;
use raftor_membership::PeerClient;
use raftor_transport::TrafficKind;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::TcpNetwork;
use crate::network::raft::RpcType;
use crate::network::raft::exchange;

impl TcpNetwork {
    /// Send one membership RPC to the node at `peer` and read its reply; connecting and
    /// the exchange share the setup timeout.
    async fn membership<Req, Resp>(&self, peer: &str, kind: RpcType, req: &Req) -> io::Result<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        let shared = &self.shared;
        let rpc = async {
            let mut stream = shared.dial(None, peer, TrafficKind::Cluster).await?;
            exchange(&mut stream, kind, req).await
        };

        shared.within_setup(rpc).await
    }
}

impl PeerClient for TcpNetwork {
    fn cluster_id<'a>(&'a self, peer: &'a str) -> BoxFuture<'a, io::Result<Option<Uuid>>> {
        Box::pin(self.membership(peer, RpcType::ClusterId, &()))
    }

    fn join<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        addr: &'a str,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move { self.membership(peer, RpcType::Join, &(node.0, addr)).await })
    }

    fn drain<'a>(&'a self, peer: &'a str, node: NodeId) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move { self.membership(peer, RpcType::Drain, &node.0).await })
    }
}
