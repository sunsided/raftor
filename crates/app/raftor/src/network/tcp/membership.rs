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

use super::Shared;
use super::TcpNetwork;
use crate::network::raft::RpcType;
use crate::network::raft::exchange;

impl Shared {
    /// Send one membership RPC to node `to`, if known, at `peer`, and read its reply;
    /// connecting and the exchange share the setup timeout.
    async fn membership<Req, Resp>(
        &self,
        to: Option<NodeId>,
        peer: &str,
        kind: RpcType,
        req: &Req,
    ) -> io::Result<Resp>
    where
        Req: Serialize + Sync,
        Resp: DeserializeOwned,
    {
        let rpc = async {
            let mut stream = self.dial(to, peer, TrafficKind::Cluster).await?.stream;
            exchange(&mut stream, kind, req).await
        };

        self.within_setup(rpc).await
    }

    /// Where node `to`, whose cluster traffic goes to `address`, serves grain calls, if it
    /// serves them on a port of their own. `None` as well when it cannot be asked, such as
    /// a node that serves no control plane: its grain calls then go to `address`.
    pub(super) async fn grain_address_of(&self, to: NodeId, address: &str) -> Option<String> {
        let asked = self.membership(Some(to), address, RpcType::GrainAddress, &());
        match asked.await {
            Ok(answer) => answer,
            Err(error) => {
                tracing::debug!(node = to.0, %error, "asking for the grain address failed");
                None
            }
        }
    }
}

impl PeerClient for TcpNetwork {
    fn cluster_id<'a>(&'a self, peer: &'a str) -> BoxFuture<'a, io::Result<Option<Uuid>>> {
        Box::pin(self.shared.membership(None, peer, RpcType::ClusterId, &()))
    }

    fn join<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        addr: &'a str,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move {
            self.shared
                .membership(None, peer, RpcType::Join, &(node.0, addr))
                .await
        })
    }

    fn drain<'a>(&'a self, peer: &'a str, node: NodeId) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move {
            self.shared
                .membership(None, peer, RpcType::Drain, &node.0)
                .await
        })
    }
}
