//! [`Outbound`]: calls to grains owned elsewhere, sent to their Shard Owner.

use std::sync::Arc;

use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;

use crate::Route;
use crate::Router;

/// Sends each call to the Shard Owner of its grain, as this node's [`Router`] sees it, and
/// retries once on a stale route.
pub struct Outbound {
    /// Resolves grains to their owners.
    router: Router,
    /// This node; grains it owns are not remote.
    local: NodeId,
    /// Carries requests to other nodes.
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

    /// Send `call` along the current route. On [`Response::Stale`], wait until this node
    /// has applied the receiver's table version and send once more along the route read
    /// then; a second rejection is [`CallError::Unavailable`]. The wait has no bound of its
    /// own: the caller's deadline cancels it.
    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        let (router, transport) = (self.router.clone(), Arc::clone(&self.transport));

        Box::pin(async move {
            let route = router.route(&call.grain).ok_or(CallError::Unavailable)?;
            let table_version = match send(transport.as_ref(), route, call.clone()).await? {
                Response::Reply(reply) => return Ok(reply),
                Response::Stale { table_version } => table_version,
            };

            tracing::debug!(grain = %call.grain, stale = ?route, table_version, "stale route, retrying");
            let route = router
                .refresh(&call.grain, table_version)
                .await
                .ok_or(CallError::Unavailable)?;
            match send(transport.as_ref(), route, call).await? {
                Response::Reply(reply) => Ok(reply),
                Response::Stale { .. } => Err(CallError::Unavailable),
            }
        })
    }
}

/// Send `call` to the owner `route` names, stamped with that route.
async fn send(
    transport: &dyn Transport,
    route: Route,
    call: RemoteCall,
) -> Result<Response, CallError> {
    let request = Request {
        call,
        shard: route.shard,
        epoch: route.epoch,
        table_version: route.table_version,
    };

    transport.send(route.owner, request).await
}
