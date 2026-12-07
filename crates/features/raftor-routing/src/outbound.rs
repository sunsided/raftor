//! [`Outbound`]: calls to grains owned elsewhere, sent to their Shard Owner.

use std::sync::Arc;

use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;

use crate::Route;
use crate::Router;

/// Sends each call to the Shard Owner of its grain, as this node's [`Router`] sees it,
/// retries once on a stale route, and waits out a Handoff.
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
    /// counts as remote, so that [`Remote::call`] answers [`CallError::Unavailable`]. A
    /// grain whose shard this node is handing off counts as remote too, so its calls wait
    /// for the Handoff like everyone else's instead of running here.
    fn is_remote(&self, grain: &GrainId) -> bool {
        self.router
            .route(grain)
            .is_none_or(|route| route.owner != self.local || route.moving_to.is_some())
    }

    fn epoch(&self, grain: &GrainId) -> Option<Epoch> {
        self.router
            .route(grain)
            .filter(|route| route.owner == self.local)
            .map(|route| route.epoch)
    }

    /// Send `call` along the current route.
    ///
    /// - On [`Response::Stale`], wait until this node has applied the receiver's table
    ///   version and send again along the route read then; a second stale answer is
    ///   [`CallError::Unavailable`].
    /// - On [`Response::Moving`], or when this node's own table shows the shard moving, wait
    ///   for this node's next table and try again, as often as it takes.
    ///
    /// The waits have no bound of their own: the caller's deadline cancels them. A call of
    /// an interface version the owner does not accept fails with
    /// [`CallError::VersionMismatch`] before it is sent (issue #123).
    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        let (router, transport) = (self.router.clone(), Arc::clone(&self.transport));

        Box::pin(async move {
            let mut route = router.route(&call.grain).ok_or(CallError::Unavailable)?;
            let mut retried = false;
            loop {
                if route.moving_to.is_some() {
                    route = next_table(&router, &call.grain, route).await?;
                    continue;
                }

                if !router.accepts(route.owner, call.interface, call.version) {
                    return Err(CallError::VersionMismatch);
                }

                match send(transport.as_ref(), route, call.clone()).await? {
                    Response::Reply(reply) => return Ok(reply),
                    Response::Moving { to } => {
                        tracing::debug!(grain = %call.grain, ?to, "shard moving, waiting");
                        route = next_table(&router, &call.grain, route).await?;
                    }
                    Response::Stale { .. } if retried => return Err(CallError::Unavailable),
                    Response::Stale { table_version } => {
                        tracing::debug!(grain = %call.grain, stale = ?route, table_version, "retrying");
                        retried = true;
                        route = router
                            .refresh(&call.grain, table_version)
                            .await
                            .ok_or(CallError::Unavailable)?;
                    }
                }
            }
        })
    }
}

/// The route to `grain` once this node has applied a table newer than `route`'s.
async fn next_table(router: &Router, grain: &GrainId, route: Route) -> Result<Route, CallError> {
    router
        .refresh(grain, route.table_version.saturating_add(1))
        .await
        .ok_or(CallError::Unavailable)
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
