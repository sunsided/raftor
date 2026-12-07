//! [`Inbound`]: the receiver's check that a request's route is current.

use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use raftor_domain::BoxFuture;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_domain::remote::Placement;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_rt::RuntimeRef;

use crate::Route;
use crate::Router;
use crate::placement::Decision;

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
    /// Epoch and is not handing it off, or, for a granted request, the shard has that Epoch
    /// and this node is active. A sender with a newer table than this node's is waited for,
    /// within the call's remaining time, or [`ONE_WAY_WAIT`] for a message without a
    /// deadline. If the wait runs out, the request is checked against this node's table as
    /// it is.
    ///
    /// The owner of a grain of a non-owner placement runs it only where its directory
    /// places it ([`Placements`](crate::Placements)), waiting within the same time if the
    /// shard's Epoch is too new to place it yet.
    ///
    /// # Errors
    ///
    /// The answer to send instead of running the request: [`Response::Moving`] while this
    /// node hands the shard off, [`Response::Placed`] when the grain runs elsewhere,
    /// [`Response::Stale`] with this node's table version when the route does not match or a
    /// wait ran out.
    pub fn admit(&self, request: &Request) -> BoxFuture<'static, Result<(), Response>> {
        let (this, grain) = (self.clone(), request.call.grain.clone());
        let (shard, epoch, version) = (request.shard, request.epoch, request.table_version);
        let (from, granted) = (request.from, request.granted);
        let request_timeout = request.call.timeout;
        let timeout = request_timeout.unwrap_or(ONE_WAY_WAIT);

        Box::pin(async move {
            let started = this.runtime.read();
            let route = if this.router.current_version() < version {
                let refresh = std::pin::pin!(this.router.refresh(&grain, version));
                match select(refresh, this.runtime.sleep(timeout)).await {
                    Either::Left((route, _)) => route,
                    Either::Right(((), _)) => this.router.route(&grain),
                }
            } else {
                this.router.route(&grain)
            };

            let route = route
                .filter(|route| route.shard == shard && route.epoch == epoch)
                .ok_or_else(|| this.stale())?;
            if let Some(to) = route.moving_to {
                return Err(Response::Moving { to });
            }

            if granted {
                return this.take_grant(&grain, route);
            }

            if route.owner != this.local {
                return Err(this.stale());
            }

            if this.router.placements.of(&grain) == Placement::Owner {
                return Ok(());
            }

            // A one-way message has no deadline; it may wait out a placement too.
            let budget = request_timeout
                .unwrap_or_else(|| ONE_WAY_WAIT.saturating_add(this.router.placements.wait()));
            let left =
                budget.saturating_sub(this.runtime.read().saturating_duration_since(started));
            this.place(&grain, route, from, left).await
        })
    }

    /// Run `grain` here under `route`, as its owner placed it: this node must be active.
    fn take_grant(&self, grain: &GrainId, route: Route) -> Result<(), Response> {
        if self.router.view.current().status(self.local) != Some(Status::Active) {
            return Err(self.stale());
        }

        self.router.placements.grant(grain, route);
        Ok(())
    }

    /// Where this node, owning `grain`'s shard under `route`, runs a call from `from`: here,
    /// or the node its directory names. Waits up to `left` for the directory to be ready.
    async fn place(
        &self,
        grain: &GrainId,
        mut route: Route,
        from: NodeId,
        left: Duration,
    ) -> Result<(), Response> {
        let deadline = self.runtime.read().checked_add(left);
        loop {
            let state = self.router.view.current();
            let now = self.runtime.read();
            let remaining =
                deadline.map_or(left, |deadline| deadline.saturating_duration_since(now));
            match self
                .router
                .placements
                .decide(grain, route, from, &state, now)
            {
                Decision::Here => return Ok(()),
                Decision::There(node) => return Err(Response::Placed { node }),
                Decision::Wait(_) | Decision::Renewing if remaining.is_zero() => {
                    return Err(self.stale());
                }
                Decision::Wait(wait) => self.runtime.sleep(wait.min(remaining)).await,
                Decision::Renewing => {
                    let applied =
                        std::pin::pin!(self.router.view.applied_past(state.last_applied()));
                    let _ = select(applied, self.runtime.sleep(remaining)).await;
                }
            }

            route = self
                .router
                .route(grain)
                .filter(|now| {
                    (now.owner, now.shard, now.epoch) == (route.owner, route.shard, route.epoch)
                        && now.moving_to.is_none()
                })
                .ok_or_else(|| self.stale())?;
        }
    }

    /// The answer to a request whose route does not match this node's table.
    fn stale(&self) -> Response {
        Response::Stale {
            table_version: self.router.current_version(),
        }
    }
}
