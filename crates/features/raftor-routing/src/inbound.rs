//! [`Inbound`]: the receiver's check that a request's route is current.

use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use raftor_domain::BoxFuture;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_rt::RuntimeRef;

use crate::Router;

/// How long a one-way message, which has no deadline, waits at the receiver for a newer
/// table than the receiver's. Long enough for a few rounds of Raft replication, short
/// enough that a receiver cut off from the leader drops the message soon.
pub const ONE_WAY_WAIT: Duration = Duration::from_secs(5);

/// Admits requests whose route matches this node's table.
#[derive(Clone)]
pub struct Inbound {
    /// This node's routes.
    router: Router,
    /// This node.
    local: NodeId,
    /// Time, to bound the wait for a newer table.
    runtime: RuntimeRef,
}

impl Inbound {
    /// The check of node `local`, against `router`'s routes.
    #[must_use]
    pub fn new(router: Router, local: NodeId, runtime: RuntimeRef) -> Self {
        Self {
            router,
            local,
            runtime,
        }
    }

    /// Whether this node may run `request`: it owns the request's shard under the request's
    /// Epoch and is not handing it off. A sender with a newer table than this node's is
    /// waited for, within the call's remaining time, or [`ONE_WAY_WAIT`] for a message
    /// without a deadline. If the wait runs out, the request is checked against this node's
    /// table as it is.
    ///
    /// # Errors
    ///
    /// The answer to send instead of running the request: [`Response::Moving`] while this
    /// node hands the shard off, [`Response::Stale`] with this node's table version when the
    /// route does not match or the wait ran out.
    pub fn admit(&self, request: &Request) -> BoxFuture<'static, Result<(), Response>> {
        let (this, grain) = (self.clone(), request.call.grain.clone());
        let (shard, epoch, version) = (request.shard, request.epoch, request.table_version);
        let timeout = request.call.timeout.unwrap_or(ONE_WAY_WAIT);

        Box::pin(async move {
            let route = if this.router.current_version() < version {
                let refresh = std::pin::pin!(this.router.refresh(&grain, version));
                match select(refresh, this.runtime.sleep(timeout)).await {
                    Either::Left((route, _)) => route,
                    Either::Right(((), _)) => this.router.route(&grain),
                }
            } else {
                this.router.route(&grain)
            };

            match route {
                Some(route)
                    if route.owner == this.local
                        && route.shard == shard
                        && route.epoch == epoch =>
                {
                    route
                        .moving_to
                        .map_or(Ok(()), |to| Err(Response::Moving { to }))
                }
                _ => Err(Response::Stale {
                    table_version: this.router.current_version(),
                }),
            }
        })
    }
}
