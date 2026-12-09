//! [`Inbound`]: the receiver's check that a request's route is current.

use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use raftor_domain::BoxFuture;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_domain::remote::MIGRATED;
use raftor_domain::remote::Op;
use raftor_domain::remote::Placement;
use raftor_domain::remote::REFUSED;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;
use raftor_rt::Instant;
use raftor_rt::RuntimeRef;

use crate::Route;
use crate::Router;
use crate::placement::Decision;

/// How long a one-way message, which has no deadline, waits at the receiver for a newer
/// table than the receiver's. Long enough for a few rounds of Raft replication, short
/// enough that a receiver cut off from the leader drops the message soon.
pub const ONE_WAY_WAIT: Duration = Duration::from_secs(5);

/// The longest an owner waits for the answer to one Adopt before it asks again.
const ADOPT_ATTEMPT: Duration = Duration::from_secs(1);

/// The first pause before an owner asks again for an unanswered Adopt; it doubles with each
/// attempt, up to [`ADOPT_ATTEMPT`].
const ADOPT_PAUSE: Duration = Duration::from_millis(50);

/// Admits requests whose route matches this node's table.
#[derive(Clone)]
pub struct Inbound {
    /// This node's routes.
    router: Router,
    /// This node.
    local: NodeId,
    /// Time, to bound the wait for a newer table.
    runtime: RuntimeRef,
    /// Carries the requests of a migration this node coordinates as Shard Owner; weak,
    /// since the transport delivers requests to this node through this check. `None`
    /// refuses every migration.
    transport: Option<Weak<dyn Transport>>,
}

impl Inbound {
    /// The check of node `local`, against `router`'s routes.
    #[must_use]
    pub fn new(router: Router, local: NodeId, runtime: RuntimeRef) -> Self {
        Self {
            router,
            local,
            runtime,
            transport: None,
        }
    }

    /// Coordinate migrations over `transport`, which reaches this node too.
    #[must_use]
    pub fn migrating(mut self, transport: &Arc<dyn Transport>) -> Self {
        self.transport = Some(Arc::downgrade(transport));
        self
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
    /// shard's Epoch is too new to place it yet. A call that names a placement its host
    /// refused ([`Request::generation`]) places the grain anew on that host, if the
    /// directory still has that placement.
    ///
    /// # Errors
    ///
    /// The answer to send instead of running the request: [`Response::Moving`] while this
    /// node hands the shard off, [`Response::Placed`] when the grain runs elsewhere,
    /// [`Response::Stale`] with this node's table version when the route does not match or a
    /// wait ran out.
    pub fn admit(&self, request: &Request) -> BoxFuture<'static, Result<(), Response>> {
        let (this, request) = (self.clone(), request.clone());

        Box::pin(async move {
            let started = this.runtime.read();
            let route = this.route_of(&request).await?;
            let (grain, from) = (&request.call.grain, request.from);
            if request.granted {
                return this.take_grant(grain, route, &request);
            }

            if route.owner != this.local {
                return Err(this.stale());
            }

            if this.router.placements.of(grain) == Placement::Owner {
                return Ok(());
            }

            // The caller names a placement its host refused: place it anew on that host.
            let state = this.router.view.current();
            let replaced = this
                .router
                .placements
                .replace(grain, route, request.generation, &state);
            if let Some((node, generation)) = replaced {
                return Err(Response::Placed { node, generation });
            }

            // A one-way message has no deadline; it may wait out a placement too.
            let budget = request
                .call
                .timeout
                .unwrap_or_else(|| ONE_WAY_WAIT.saturating_add(this.router.placements.wait()));
            let left =
                budget.saturating_sub(this.runtime.read().saturating_duration_since(started));
            this.place(grain, route, from, left).await
        })
    }

    /// The route of `request`'s grain, once this node's table is as new as the sender's or
    /// the wait for it ran out, if it matches the request's shard and Epoch and the shard
    /// is not moving.
    async fn route_of(&self, request: &Request) -> Result<Route, Response> {
        let grain = &request.call.grain;
        let timeout = request.call.timeout.unwrap_or(ONE_WAY_WAIT);
        let route = if self.router.current_version() < request.table_version {
            let refresh = std::pin::pin!(self.router.refresh(grain, request.table_version));
            match select(refresh, self.runtime.sleep(timeout)).await {
                Either::Left((route, _)) => route,
                Either::Right(((), _)) => self.router.route(grain),
            }
        } else {
            self.router.route(grain)
        };

        let route = route
            .filter(|route| route.shard == request.shard && route.epoch == request.epoch)
            .ok_or_else(|| self.stale())?;
        if let Some(to) = route.moving_to {
            return Err(Response::Moving { to });
        }

        Ok(route)
    }

    /// Run `grain` here under `route`, as its owner placed it in `request`: this node must
    /// be active, and the placement not stale ([`Placements::accept`]).
    ///
    /// [`Placements::accept`]: crate::Placements
    fn take_grant(&self, grain: &GrainId, route: Route, request: &Request) -> Result<(), Response> {
        let state = self.router.view.current();
        let accepted = state.status(self.local) == Some(Status::Active)
            && self.router.placements.accept(
                grain,
                route,
                request.generation,
                request.table_version,
                &state,
                self.local,
            );

        accepted.then_some(()).ok_or_else(|| self.stale())
    }

    /// Whether this node may give up `request`'s grain for a migration: the route matches,
    /// and it holds no grant newer than the request's generation. From then on it refuses
    /// calls placed under that generation or an older one ([`Op::Release`]); the caller
    /// stops the activation.
    ///
    /// # Errors
    ///
    /// The answer to send instead: as for [`Inbound::admit`], or a [`REFUSED`] reply when
    /// the release is older than the grant.
    pub fn release(&self, request: &Request) -> BoxFuture<'static, Result<(), Response>> {
        let (this, request) = (self.clone(), request.clone());

        Box::pin(async move {
            let route = this.route_of(&request).await?;
            let released =
                this.router
                    .placements
                    .release(&request.call.grain, route, request.generation);

            released
                .then_some(())
                .ok_or_else(|| Response::Reply(vec![REFUSED]))
        })
    }

    /// Run `request`'s grain here, moved from another node ([`Op::Adopt`]). `keep(true)`
    /// stores the migration context before this node takes the grant, so that no call
    /// activates the grain without it; `keep(false)` drops it again when the grant is
    /// refused. An Adopt of a placement this node holds already, or an older one, keeps
    /// no context: it repeats one whose answer was lost, and the grain may have used the
    /// context since.
    ///
    /// # Errors
    ///
    /// The answer to send instead, as for [`Inbound::admit`].
    pub fn adopt(
        &self,
        request: &Request,
        keep: impl Fn(bool) + Send + 'static,
    ) -> BoxFuture<'static, Result<(), Response>> {
        let (this, request) = (self.clone(), request.clone());

        Box::pin(async move {
            let route = this.route_of(&request).await?;
            if this.router.view.current().status(this.local) != Some(Status::Active) {
                return Err(this.stale());
            }

            let grain = &request.call.grain;
            if this
                .router
                .placements
                .holds(grain, route, request.generation)
            {
                return Ok(());
            }

            keep(true);
            let taken = this.take_grant(&request.call.grain, route, &request);
            if taken.is_err() {
                keep(false);
            }

            taken
        })
    }

    /// As Shard Owner, forget where `request`'s grain runs, as the node it was placed on
    /// reports it idle ([`Op::Idle`]), and answer [`MIGRATED`] or [`REFUSED`].
    ///
    /// The owner holds calls to the grain as for a move, and asks the reporting node to
    /// give the placement up ([`Op::Forget`]). If it does, the entry goes, and the next
    /// call places the grain anew. If it refuses, because the grain runs there again, the
    /// placement stays as it was. Without an answer, the grain stays placed there under a
    /// new generation, which that node accepts again. A report about another placement
    /// than the directory's current one is refused.
    pub fn idle(&self, request: &Request) -> BoxFuture<'static, Response> {
        let (this, request) = (self.clone(), request.clone());

        Box::pin(async move {
            let route = match this.route_of(&request).await {
                Ok(route) if route.owner == this.local => route,
                Ok(_) => return this.stale(),
                Err(refusal) => return refusal,
            };

            Response::Reply(vec![this.retire(&request, route).await])
        })
    }

    /// [`Inbound::idle`] of `request`'s grain under `route`.
    async fn retire(&self, request: &Request, route: Route) -> u8 {
        let placements = &self.router.placements;
        let Some(moving) = placements.begin_move(&request.call.grain, route) else {
            return REFUSED;
        };
        if moving.source() != (request.from, request.generation) {
            moving.cancel();
            return REFUSED;
        }

        let (source, placed_as) = moving.source();
        let answer = self.exchange(source, request, route, Op::Forget, placed_as, Vec::new());
        match answer.await.as_deref() {
            Some([MIGRATED, ..]) => {
                moving.forget();
                MIGRATED
            }
            Some(_) => {
                moving.cancel();
                REFUSED
            }
            // Dropping the move places the grain where it ran, under a new generation.
            None => REFUSED,
        }
    }

    /// As the node `request`'s grain was placed on, give that placement up if `active`
    /// finds no activation of it here ([`Op::Forget`]).
    ///
    /// # Errors
    ///
    /// The answer to send instead, as for [`Inbound::admit`].
    pub fn forget(
        &self,
        request: &Request,
        active: impl FnOnce() -> bool + Send + 'static,
    ) -> BoxFuture<'static, Result<bool, Response>> {
        let (this, request) = (self.clone(), request.clone());

        Box::pin(async move {
            let route = this.route_of(&request).await?;
            let grain = &request.call.grain;

            Ok(this
                .router
                .placements
                .forget(grain, route, request.generation, active))
        })
    }

    /// As Shard Owner, move the activation of `request`'s grain to node `to`
    /// ([`Op::Migrate`]), and answer [`MIGRATED`] or [`REFUSED`].
    ///
    /// The owner holds calls to the grain while it moves. It asks the node running the
    /// grain to release it: that answer is the commit point. Then it hands the migration
    /// context to `to` and places the grain there under a new generation, asking `to` again
    /// while it does not answer, within the request's time. Without an answer to the
    /// release, it keeps the grain where it ran, under a new generation, which that node
    /// accepts again. A grain of [`Placement::Owner`], a target that is not active or older
    /// than this node, and a second move of the same grain are refused.
    pub fn migrate(&self, request: &Request, to: NodeId) -> BoxFuture<'static, Response> {
        let (this, request) = (self.clone(), request.clone());

        Box::pin(async move {
            let route = match this.route_of(&request).await {
                Ok(route) if route.owner == this.local => route,
                Ok(_) => return this.stale(),
                Err(refusal) => return refusal,
            };

            Response::Reply(vec![this.move_grain(&request, route, to).await])
        })
    }

    /// [`Inbound::migrate`] of `request`'s grain under `route` to `to`.
    async fn move_grain(&self, request: &Request, route: Route, to: NodeId) -> u8 {
        let started = self.runtime.read();
        let (grain, placements) = (&request.call.grain, &self.router.placements);
        let state = self.router.view.current();
        let fits = placements.of(grain) != Placement::Owner
            && state.status(to) == Some(Status::Active)
            && state.at_least_as_new(to, self.local);
        let Some(mut moving) = fits.then(|| placements.begin_move(grain, route)).flatten() else {
            return REFUSED;
        };

        let (source, placed_as) = moving.source();
        if source == to {
            // Placed anew where it runs: the activation stays, and a node that never took
            // the last grant, such as after a failed adopt, takes this one.
            moving.finish(to, placements.next_generation());
            return MIGRATED;
        }

        let released = self.ask(source, request, route, Op::Release, placed_as, Vec::new());
        let Some(context) = released.await else {
            // Dropping the move keeps the grain on its source.
            return REFUSED;
        };

        moving.released(to);
        let generation = placements.next_generation();
        let adopted = self.hand_over(to, request, route, (generation, context), started);
        if !adopted.await {
            tracing::warn!(grain = %grain, ?to, "migration context not delivered");
        }
        moving.finish(to, generation);

        MIGRATED
    }

    /// Send `op` for `request`'s grain under `route` and `generation` to node `to`, with
    /// `context` as its arguments, within the request's time. Returns what follows the
    /// [`MIGRATED`] byte of the answer; `None` for any other answer or none.
    async fn ask(
        &self,
        to: NodeId,
        request: &Request,
        route: Route,
        op: Op,
        generation: u64,
        context: Vec<u8>,
    ) -> Option<Vec<u8>> {
        let answer = self
            .exchange(to, request, route, op, generation, context)
            .await?;

        match answer.split_first() {
            Some((&MIGRATED, rest)) => Some(rest.to_vec()),
            _ => None,
        }
    }

    /// Hand the migration `context` of `request`'s grain to node `to` under `route` and
    /// `generation` ([`Op::Adopt`]). While `to` does not answer, ask again after a pause
    /// that doubles, until the request's time since `started` ran out; `to` keeps the
    /// context of a repeated Adopt only once ([`Inbound::adopt`]). An answer ends it.
    /// Returns whether `to` took the context.
    async fn hand_over(
        &self,
        to: NodeId,
        request: &Request,
        route: Route,
        (generation, context): (u64, Vec<u8>),
        started: Instant,
    ) -> bool {
        let budget = request.call.timeout.unwrap_or(ONE_WAY_WAIT);
        let left = || budget.saturating_sub(self.runtime.read().saturating_duration_since(started));
        // The first attempt waits what is left, up to ADOPT_ATTEMPT, but at least
        // ADOPT_PAUSE: the release already happened, so the context is offered once even
        // when the release used up the request's time.
        let (mut wait, mut pause) = (left().max(ADOPT_PAUSE).min(ADOPT_ATTEMPT), ADOPT_PAUSE);
        loop {
            let mut ask = request.clone();
            ask.call.timeout = Some(wait);
            let sent = self.send(to, &ask, route, Op::Adopt, generation, context.clone());
            if let Some(answer) = sent.await {
                return matches!(answer, Response::Reply(reply) if reply.first() == Some(&MIGRATED));
            }

            self.runtime.sleep(pause.min(left())).await;
            pause = pause.saturating_mul(2).min(ADOPT_ATTEMPT);
            wait = left().min(ADOPT_ATTEMPT);
            if wait.is_zero() {
                return false;
            }
        }
    }

    /// [`Inbound::ask`], returning the whole reply; `None` when there was none in time.
    async fn exchange(
        &self,
        to: NodeId,
        request: &Request,
        route: Route,
        op: Op,
        generation: u64,
        context: Vec<u8>,
    ) -> Option<Vec<u8>> {
        match self
            .send(to, request, route, op, generation, context)
            .await?
        {
            Response::Reply(answer) => Some(answer),
            _ => None,
        }
    }

    /// Send `op` for `request`'s grain under `route` and `generation` to node `to`, with
    /// `context` as its arguments, within the request's time. Returns the answer; `None`
    /// when none came in time or the transport failed.
    async fn send(
        &self,
        to: NodeId,
        request: &Request,
        route: Route,
        op: Op,
        generation: u64,
        context: Vec<u8>,
    ) -> Option<Response> {
        let transport = self.transport.as_ref()?.upgrade()?;
        let timeout = request.call.timeout.unwrap_or(ONE_WAY_WAIT);
        let mut call = request.call.clone();
        call.args = context;
        call.timeout = Some(timeout);
        let ask = Request {
            call,
            shard: route.shard,
            epoch: route.epoch,
            table_version: route.table_version,
            from: self.local,
            granted: false,
            generation,
            op,
        };

        let sent = std::pin::pin!(transport.send(to, ask));
        let Either::Left((Ok(answer), _)) = select(sent, self.runtime.sleep(timeout)).await else {
            return None;
        };

        Some(answer)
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
                Decision::There(node, generation) => {
                    return Err(Response::Placed { node, generation });
                }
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
