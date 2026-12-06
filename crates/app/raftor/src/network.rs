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
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Transport;

/// An in-process network: nodes built with the same network reach each other's grains.
///
/// Calls cross it as encoded bytes, as they will over TCP. Dropping a call in flight drops
/// the receiver's side too, which cancels the turn.
///
/// # Examples
///
/// See [`NodeBuilder::cluster`](crate::NodeBuilder::cluster).
#[derive(Clone, Default)]
pub struct MemoryNetwork {
    /// The nodes on the network, by id. A node that was dropped leaves a dead entry.
    nodes: Arc<Mutex<HashMap<NodeId, Weak<Host>>>>,
}

impl MemoryNetwork {
    /// An empty network.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Put `host` on the network as node `id`, replacing any node of that id.
    pub(crate) fn attach(&self, id: NodeId, host: &Arc<Host>) {
        self.lock().insert(id, Arc::downgrade(host));
    }

    /// The node map. A panic while it was held cannot leave it half-changed, so a poisoned
    /// lock is used as is.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<NodeId, Weak<Host>>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Transport for MemoryNetwork {
    /// [`CallError::Unavailable`] when no live node `to` is on the network.
    fn send(&self, to: NodeId, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        let host = self.lock().get(&to).and_then(Weak::upgrade);
        let Some(host) = host else {
            return Box::pin(std::future::ready(Err(CallError::Unavailable)));
        };

        let reply = host.call_encoded(call);
        Box::pin(async move { Ok(reply.await) })
    }
}
