//! [`MemoryNetwork`]: nodes of one process calling each other's grains (ROADMAP step 4).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;

use raftor_activation::Host;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;
use raftor_routing::Inbound;

/// An in-process network: nodes built with the same network reach each other's grains.
///
/// Calls cross it as encoded bytes, as they will over TCP. A node runs a request only if
/// its route is current there ([`Inbound`]). Dropping a call in flight drops the
/// receiver's side too, which cancels the turn.
///
/// # Examples
///
/// See [`NodeBuilder::cluster`](crate::NodeBuilder::cluster).
#[derive(Clone, Default)]
pub struct MemoryNetwork {
    /// The nodes on the network, by id. A node that was dropped leaves a dead entry.
    nodes: Arc<Mutex<HashMap<NodeId, Entry>>>,
}

/// One node on the network.
#[derive(Clone)]
struct Entry {
    /// Its activations; dead once the node is dropped.
    host: Weak<Host>,
    /// Its check of incoming routes.
    inbound: Inbound,
}

impl MemoryNetwork {
    /// An empty network.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Put `host` on the network as node `id`, admitting requests with `inbound`, replacing
    /// any node of that id.
    pub(crate) fn attach(&self, id: NodeId, host: &Arc<Host>, inbound: Inbound) {
        let host = Arc::downgrade(host);
        self.lock().insert(id, Entry { host, inbound });
    }

    /// The node map. A panic while it was held cannot leave it half-changed, so a poisoned
    /// lock is used as is.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<NodeId, Entry>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Transport for MemoryNetwork {
    /// [`CallError::Unavailable`] when no live node `to` is on the network.
    fn send(
        &self,
        to: NodeId,
        request: Request,
    ) -> BoxFuture<'static, Result<Response, CallError>> {
        let entry = self.lock().get(&to).cloned();
        let Some((host, inbound)) = entry.and_then(|e| Some((e.host.upgrade()?, e.inbound))) else {
            return Box::pin(std::future::ready(Err(CallError::Unavailable)));
        };

        Box::pin(async move {
            if let Err(table_version) = inbound.admit(&request).await {
                return Ok(Response::Stale { table_version });
            }

            Ok(Response::Reply(host.call_encoded(request.call).await))
        })
    }
}
