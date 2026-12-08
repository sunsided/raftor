//! Membership RPCs to peers known only by address: the calling side of `ClusterId`,
//! `Join` and `Drain` ([`PeerClient`]), each on a connection of its own.

use std::collections::BTreeMap;
use std::io;

use raftor_domain::BoxFuture;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::Uuid;
use raftor_domain::control::Admission;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::Load;
use raftor_domain::control::NodeId;
use raftor_domain::control::ShardLoads;
use raftor_domain::control::Status;
use raftor_domain::control::Versions;
use raftor_membership::PeerClient;
use raftor_transport::TrafficKind;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::Local;
use super::Shared;
use super::TcpNetwork;
use crate::network::raft::CodePayload;
use crate::network::raft::RpcType;
use crate::network::raft::ServePayload;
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

impl Shared {
    /// The load on node `node`'s shards since it was last asked: read here for this node,
    /// asked over its cluster address for any other. A node that cannot be asked counts as
    /// no load.
    async fn load_of(&self, local: &Local, node: NodeId) -> BTreeMap<u64, Load> {
        if node == local.id {
            let calls = local.host.upgrade().map(|host| host.take_calls());
            return local
                .view
                .current()
                .load_per_shard(calls.unwrap_or_default());
        }

        let Some(address) = (self.addresses)(node) else {
            return BTreeMap::new();
        };
        match self
            .membership(Some(node), &address, RpcType::Load, &())
            .await
        {
            Ok(load) => load,
            Err(error) => {
                tracing::debug!(node = node.0, %error, "asking for the load failed");
                BTreeMap::new()
            }
        }
    }
}

impl ShardLoads for TcpNetwork {
    /// Asks the active members one after another, each within the setup timeout.
    fn shard_loads(&self) -> BoxFuture<'_, BTreeMap<u64, Load>> {
        Box::pin(async move {
            let Some(local) = self.shared.local.get() else {
                return BTreeMap::new();
            };
            let state = local.view.current();
            let active = state
                .members()
                .filter(|(_, status)| *status == Status::Active)
                .map(|(node, _)| node);

            let mut total = BTreeMap::<u64, Load>::new();
            for node in active {
                for (shard, load) in self.shared.load_of(local, node).await {
                    let sum = total.entry(shard).or_default();
                    *sum = sum.plus(load);
                }
            }

            total
        })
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
        ephemeral: bool,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        let kind = if ephemeral {
            RpcType::JoinEphemeral
        } else {
            RpcType::Join
        };
        Box::pin(async move {
            self.shared
                .membership(None, peer, kind, &(node.0, addr))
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

    fn serve<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        interface: InterfaceId,
        versions: Versions,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move {
            let payload: ServePayload = (node.0, interface, versions);
            self.shared
                .membership(None, peer, RpcType::Serve, &payload)
                .await
        })
    }

    fn code<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        grain_type: GrainTypeId,
        digest: Option<CodeDigest>,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move {
            let payload: CodePayload = (node.0, grain_type, digest);
            self.shared
                .membership(None, peer, RpcType::Code, &payload)
                .await
        })
    }

    fn renew<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        incarnation: u64,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        Box::pin(async move {
            self.shared
                .membership(None, peer, RpcType::Renew, &(node.0, incarnation))
                .await
        })
    }
}
