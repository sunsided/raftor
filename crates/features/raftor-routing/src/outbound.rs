//! [`Outbound`]: calls to grains owned elsewhere, sent to their Shard Owner.

use std::sync::Arc;

use futures_util::future::Either;
use futures_util::future::select;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::MIGRATED;
use raftor_domain::remote::Op;
use raftor_domain::remote::Placement;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;
use raftor_rt::RuntimeRef;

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

impl Outbound {
    /// The grains this node runs for other owners, each with its owner: what it moves off
    /// before it leaves (issue #171).
    #[must_use]
    pub fn placed_here(&self) -> Vec<(GrainId, NodeId)> {
        self.router.placements.placed_here(self.local)
    }

    /// Ask the Shard Owner of `call`'s grain to move its activation to node `to` (issue
    /// #128); `call` names the grain and how long to wait, as `runtime` tells, its method
    /// and arguments are not used. Returns whether the grain runs on `to` now.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the grain has no owner, its shard is moving, or the
    /// route was stale twice; [`CallError::Timeout`] when the time ran out; a
    /// [`CallError`] of the transport when the owner cannot be reached.
    pub async fn migrate(
        &self,
        call: RemoteCall,
        to: NodeId,
        runtime: &RuntimeRef,
    ) -> Result<bool, CallError> {
        let timeout = call.timeout.unwrap_or_default();
        let asked = std::pin::pin!(self.ask_migrate(call, to));
        match select(asked, runtime.sleep(timeout)).await {
            Either::Left((answer, _)) => answer,
            Either::Right(((), _)) => Err(CallError::Timeout),
        }
    }

    /// [`Outbound::migrate`] without its time bound.
    async fn ask_migrate(&self, call: RemoteCall, to: NodeId) -> Result<bool, CallError> {
        let mut route = self
            .router
            .route(&call.grain)
            .ok_or(CallError::Unavailable)?;
        for _ in 0..2 {
            let request = Request {
                call: call.clone(),
                shard: route.shard,
                epoch: route.epoch,
                table_version: route.table_version,
                from: self.local,
                granted: false,
                generation: 0,
                op: Op::Migrate { to },
            };
            match self.transport.send(route.owner, request).await? {
                Response::Reply(answer) => return Ok(answer.first() == Some(&MIGRATED)),
                Response::Stale { table_version } => {
                    route = self
                        .router
                        .refresh(&call.grain, table_version)
                        .await
                        .ok_or(CallError::Unavailable)?;
                }
                Response::Moving { .. } | Response::Placed { .. } => break,
            }
        }

        Err(CallError::Unavailable)
    }
}

impl Remote for Outbound {
    /// Before bootstrap no grain has an owner, and no node may activate it: such a grain
    /// counts as remote, so that [`Remote::call`] answers [`CallError::Unavailable`]. A
    /// grain whose shard this node is handing off counts as remote too, so its calls wait
    /// for the Handoff like everyone else's instead of running here. A grain of a
    /// non-owner placement is local only while this node holds a valid grant for it, even
    /// on its owner, so that every first call goes through the owner's directory.
    fn is_remote(&self, grain: &GrainId) -> bool {
        if self.router.placements.of(grain) != Placement::Owner {
            return self.router.granted(grain, self.local).is_none();
        }

        self.router
            .route(grain)
            .is_none_or(|route| route.owner != self.local || route.moving_to.is_some())
    }

    fn epoch(&self, grain: &GrainId) -> Option<Epoch> {
        self.placement(grain).map(|(epoch, _)| epoch)
    }

    fn placement(&self, grain: &GrainId) -> Option<(Epoch, u64)> {
        if self.router.placements.of(grain) != Placement::Owner {
            return self.router.granted(grain, self.local);
        }

        self.router
            .route(grain)
            .filter(|route| route.owner == self.local)
            .map(|route| (route.epoch, 0))
    }

    /// For a grain of a non-owner placement without a grant here: whether this node owns
    /// its shard and places it on itself now.
    fn claim(&self, grain: &GrainId) -> bool {
        if self.router.placements.of(grain) == Placement::Owner {
            return !self.is_remote(grain);
        }

        if self.router.granted(grain, self.local).is_some() {
            return true;
        }

        self.router
            .route(grain)
            .filter(|route| route.owner == self.local && route.moving_to.is_none())
            .is_some_and(|route| {
                self.router
                    .placements
                    .claim(grain, route, &self.router.view.current())
            })
    }

    /// Report a placed grain whose activation here went for being idle to its owner
    /// ([`Op::Idle`]), once, if this node holds a grant of it.
    fn idle(&self, grain: &GrainId) -> BoxFuture<'static, ()> {
        let held = self.router.placements.held(grain);
        let owner = held
            .and_then(|_| self.router.route(grain))
            .map(|route| route.owner);
        let (Some((route, generation)), Some(owner)) = (held, owner) else {
            return Box::pin(std::future::ready(()));
        };

        let request = Request {
            call: RemoteCall {
                grain: grain.clone(),
                interface: raftor_domain::InterfaceId(0),
                version: 0,
                method: raftor_domain::MethodId(0),
                args: Vec::new(),
                chain: raftor_domain::CallChain::root(),
                timeout: Some(crate::ONE_WAY_WAIT),
            },
            shard: route.shard,
            epoch: route.epoch,
            table_version: route.table_version,
            from: self.local,
            granted: false,
            generation,
            op: Op::Idle,
        };
        let (transport, grain) = (Arc::clone(&self.transport), grain.clone());
        Box::pin(async move {
            // Best effort: a lost report only leaves the owner's entry in place.
            if let Err(error) = transport.send(owner, request).await {
                tracing::debug!(%grain, "idle report not delivered: {error}");
            }
        })
    }

    /// Send `call` along the current route.
    ///
    /// - On [`Response::Stale`] from the owner, wait until this node has applied the
    ///   receiver's table version and send again along the route read then; a second stale
    ///   answer is [`CallError::Unavailable`].
    /// - On [`Response::Stale`] from the node the owner placed the grain on, ask the owner
    ///   again the same way, naming the refused generation, so that it places the grain
    ///   anew on that node (issue #141). After [`REFUSALS`] such asks, the next refusal is
    ///   [`CallError::Unavailable`]. A count bounds them, as a one-way message has no
    ///   deadline.
    /// - On [`Response::Moving`], or when this node's own table shows the shard moving, wait
    ///   for this node's next table and try again, as often as it takes.
    /// - On [`Response::Placed`], send the call, granted, to the node the owner placed the
    ///   grain on, under the same route; that node may be this one.
    ///
    /// The waits have no bound of their own: the caller's deadline cancels them. A call of
    /// an interface version the owner does not accept fails with
    /// [`CallError::VersionMismatch`] before it is sent (issue #123).
    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        let (router, transport) = (self.router.clone(), Arc::clone(&self.transport));
        let local = self.local;

        Box::pin(async move {
            let route = router.route(&call.grain).ok_or(CallError::Unavailable)?;
            if let Some(reply) = try_hint(&router, transport.as_ref(), local, &call, route).await? {
                return Ok(reply);
            }

            deliver(&router, transport.as_ref(), local, &call, route).await
        })
    }
}

/// How often a call asks the owner again after the node it placed the grain on refused
/// the granted call ([`Remote::call`]).
pub const REFUSALS: u8 = 3;

/// What a call learned so far on its way ([`deliver`]).
#[derive(Default)]
struct Progress {
    /// Whether the owner answered stale once already.
    retried: bool,
    /// How often a placed node refused the granted call.
    refusals: u8,
    /// Where the owner placed the grain, under which generation, for the next send.
    placed: Option<(NodeId, u64)>,
    /// The generation of the placement last refused, which the next ask names; 0 for none.
    refused: u64,
}

/// [`Remote::call`] of `call` from node `local` along `route`, past the hint.
async fn deliver(
    router: &Router,
    transport: &dyn Transport,
    local: NodeId,
    call: &RemoteCall,
    mut route: Route,
) -> Result<Vec<u8>, CallError> {
    let mut at = Progress::default();
    loop {
        if route.moving_to.is_some() {
            route = next_table(router, &call.grain, route).await?;
            continue;
        }

        if !router.accepts(route.owner, call.interface, call.version) {
            return Err(CallError::VersionMismatch);
        }

        let to = Target {
            route,
            local,
            placed: at.placed,
            refused: at.refused,
        };
        let table_version = match send(transport, to, call.clone()).await? {
            Response::Reply(reply) => return Ok(reply),
            Response::Placed { node, generation } if at.placed.is_none() => {
                if node != local {
                    router
                        .placements
                        .remember(&call.grain, &route, node, generation);
                }
                at.placed = Some((node, generation));
                continue;
            }
            Response::Placed { .. } => return Err(CallError::Unavailable),
            Response::Moving { to } => {
                tracing::debug!(grain = %call.grain, ?to, "shard moving, waiting");
                at.placed = None;
                route = next_table(router, &call.grain, route).await?;
                continue;
            }
            Response::Stale { table_version } => table_version,
        };

        at.stale()?;
        tracing::debug!(grain = %call.grain, stale = ?route, table_version, "retrying");
        route = router
            .refresh(&call.grain, table_version)
            .await
            .ok_or(CallError::Unavailable)?;
    }
}

impl Progress {
    /// Note a stale answer to the last send: a refusal of the granted call by the placed
    /// node, or a stale route at the owner. The next send goes to the owner.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the owner was stale twice, or the placed node
    /// refused more than [`REFUSALS`] times.
    fn stale(&mut self) -> Result<(), CallError> {
        match self.placed.take() {
            Some((_, generation)) if self.refusals < REFUSALS => {
                self.refusals = self.refusals.saturating_add(1);
                self.refused = generation;
            }
            None if !self.retried => self.retried = true,
            _ => return Err(CallError::Unavailable),
        }

        Ok(())
    }
}

/// Send `call` under `route` straight to the node its last call found the grain placed
/// on, granted, if node `local` remembers one ([`Placements::hint`]). Returns the reply;
/// `None` when there is no hint, or the node no longer runs the grain under it, so the
/// call must go to the owner. The hint is forgotten then.
///
/// # Errors
///
/// The [`CallError`] of the transport. The hint is forgotten, and the call is not sent
/// again: it may have run.
///
/// [`Placements::hint`]: crate::Placements
async fn try_hint(
    router: &Router,
    transport: &dyn Transport,
    local: NodeId,
    call: &RemoteCall,
    route: Route,
) -> Result<Option<Vec<u8>>, CallError> {
    let state = router.view.current();
    let Some(hint) = router.placements.hint(&call.grain, &route, &state, local) else {
        return Ok(None);
    };
    // The owner's check too, so a call it would refuse fails with VersionMismatch as before.
    let accepts = |node| router.accepts(node, call.interface, call.version);
    if !accepts(route.owner) || !accepts(hint.node) {
        return Ok(None);
    }

    let to = Target {
        route: Route {
            table_version: hint.table_version,
            ..route
        },
        local,
        placed: Some((hint.node, hint.generation)),
        refused: 0,
    };
    let answer = send(transport, to, call.clone()).await;
    if !matches!(answer, Ok(Response::Reply(_))) {
        router.placements.forget_hint(&call.grain);
    }

    match answer? {
        Response::Reply(reply) => Ok(Some(reply)),
        _ => Ok(None),
    }
}

/// The route to `grain` once this node has applied a table newer than `route`'s.
async fn next_table(router: &Router, grain: &GrainId, route: Route) -> Result<Route, CallError> {
    router
        .refresh(grain, route.table_version.saturating_add(1))
        .await
        .ok_or(CallError::Unavailable)
}

/// Where a call goes, and on whose behalf.
#[derive(Clone, Copy)]
struct Target {
    /// The route the call is sent under.
    route: Route,
    /// The sending node.
    local: NodeId,
    /// The node the owner placed the grain on, and the generation of that placement;
    /// `None` to send to the owner.
    placed: Option<(NodeId, u64)>,
    /// For a send to the owner, the generation of a placement the placed node refused;
    /// 0 for none.
    refused: u64,
}

/// Send `call` to `to`'s placed node, granted, or else to its owner, stamped with its route.
async fn send(
    transport: &dyn Transport,
    to: Target,
    call: RemoteCall,
) -> Result<Response, CallError> {
    let route = to.route;
    let request = Request {
        call,
        shard: route.shard,
        epoch: route.epoch,
        table_version: route.table_version,
        from: to.local,
        granted: to.placed.is_some(),
        generation: to.placed.map_or(to.refused, |(_, generation)| generation),
        op: Op::Call,
    };

    transport
        .send(to.placed.map_or(route.owner, |(node, _)| node), request)
        .await
}
