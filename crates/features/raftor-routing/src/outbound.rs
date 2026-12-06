//! [`Outbound`]: calls to grains owned elsewhere, sent to their Shard Owner.

use std::sync::Arc;

use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Transport;

use crate::Router;

/// Sends each call to the Shard Owner of its grain, as this node's [`Router`] sees it.
pub struct Outbound {
    /// Resolves grains to their owners.
    router: Router,
    /// This node; grains it owns are not remote.
    local: NodeId,
    /// Carries calls to other nodes.
    transport: Arc<dyn Transport>,
}

impl Outbound {
    /// Calls from node `local`, routed by `router` and carried by `transport`.
    #[must_use]
    pub fn new(router: Router, local: NodeId, transport: Arc<dyn Transport>) -> Self {
        Self {
            router,
            local,
            transport,
        }
    }
}

impl Remote for Outbound {
    /// Before bootstrap no grain has an owner, and no node may activate it: such a grain
    /// counts as remote, so that [`Remote::call`] answers [`CallError::Unavailable`].
    fn is_remote(&self, grain: &GrainId) -> bool {
        self.router
            .route(grain)
            .is_none_or(|route| route.owner != self.local)
    }

    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        match self.router.route(&call.grain) {
            Some(route) => self.transport.send(route.owner, call),
            None => Box::pin(std::future::ready(Err(CallError::Unavailable))),
        }
    }
}
