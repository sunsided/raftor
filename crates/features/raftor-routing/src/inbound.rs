//! [`Inbound`]: the receiver's check that a request's route is current.

use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use raftor_domain::BoxFuture;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Request;
use raftor_rt::RuntimeRef;

use crate::Router;

/// Admits requests whose route matches this node's table.
#[derive(Clone)]
pub struct Inbound {
    /// This node's routes.
    router: Router,
    /// This node.
    local: NodeId,
    /// Time, to bound the wait for a newer table.
    runtime: RuntimeRef,
    /// How long a one-way message, which has no deadline, waits for a newer table.
    one_way_wait: Duration,
}

impl Inbound {
    /// The check of node `local`, against `router`'s routes; a one-way message waits at
    /// most `one_way_wait` for a newer table.
    #[must_use]
    pub fn new(router: Router, local: NodeId, runtime: RuntimeRef, one_way_wait: Duration) -> Self {
        Self {
            router,
            local,
            runtime,
            one_way_wait,
        }
    }

    /// Whether this node may run `request`: it owns the request's shard under the request's
    /// Epoch. A sender with a newer table than this node's is waited for, within the call's
    /// remaining time, or the one-way wait for a message without a deadline. If the wait
    /// runs out, the request is checked against this node's table as it is.
    ///
    /// # Errors
    ///
    /// This node's table version, for a [`Response::Stale`] answer, when the route does not
    /// match or the wait ran out.
    ///
    /// [`Response::Stale`]: raftor_domain::remote::Response::Stale
    pub fn admit(&self, request: &Request) -> BoxFuture<'static, Result<(), u64>> {
        let (this, grain) = (self.clone(), request.call.grain.clone());
        let (shard, epoch, version) = (request.shard, request.epoch, request.table_version);
        let timeout = request.call.timeout.unwrap_or(self.one_way_wait);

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
                    Ok(())
                }
                _ => Err(this.router.current_version()),
            }
        })
    }
}
