//! Routing (ROADMAP step 4): which node owns a grain, and under which Epoch.
//!
//! A [`Router`] resolves a [`GrainId`] to its [`Route`] from the committed control state
//! ([`ControlView`]). The state is an immutable snapshot that the control plane replaces
//! after every command, so it is already the route cache: lookups take no lock and never go
//! to the network, and the cache is keyed by its table version, the log index of the last
//! command ([`ControlState::last_applied`]).
//!
//! A request carries the route its sender used ([`Outbound`]). A receiver that disagrees
//! ([`Inbound`]) answers with its own table version; the sender then calls
//! [`Router::refresh`] to wait until its node has applied that version, and retries once.
//! An owner handing the shard off answers that it is moving; the sender then waits for its
//! next table and retries, within the call's deadline.
//!
//! A grain of a type placed elsewhere than on its owner ([`Placements`], issue #127) runs on
//! the node the owner names; the owner keeps that directory.
//!
//! [`ControlState::last_applied`]: raftor_domain::control::ControlState::last_applied

#![forbid(unsafe_code)]

use std::sync::Arc;

use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::InterfaceId;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Shard;

mod inbound;
mod outbound;
mod placement;

pub use crate::inbound::Inbound;
pub use crate::inbound::ONE_WAY_WAIT;
pub use crate::outbound::Outbound;
pub use crate::outbound::REFUSALS;
pub use crate::placement::FLOORS;
pub use crate::placement::Placements;

/// Where a call to a grain goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Route {
    /// The Shard Owner, which runs the grain's activations.
    pub owner: NodeId,
    /// The first hash of the grain's shard, which names the shard.
    pub shard: u64,
    /// The shard's Epoch; the owner rejects requests that carry another one.
    pub epoch: Epoch,
    /// The Epoch the shard was last assigned an owner under ([`ControlState::assigned`]),
    /// from this node's own table. Splits keep it, so grants of placed grains hold under it.
    pub assigned: Epoch,
    /// The table version the route was read from.
    pub table_version: u64,
    /// The node a Handoff is moving the shard to; while set, the owner refuses calls.
    pub moving_to: Option<NodeId>,
}

impl Route {
    /// The route to `shard` in `state`.
    #[must_use]
    pub fn new(state: &ControlState, shard: &Shard) -> Self {
        Self {
            owner: shard.owner,
            shard: shard.first,
            epoch: shard.epoch,
            assigned: state.assigned(shard),
            table_version: state.last_applied(),
            moving_to: shard.moving_to,
        }
    }
}

/// Resolves grains to routes from a node's view of the control plane.
#[derive(Clone)]
pub struct Router {
    /// The committed control state.
    view: Arc<dyn ControlView>,
    /// Where grains of non-owner placements run, shared by every clone.
    placements: Arc<Placements>,
}

impl Router {
    /// A router over `view`, for grains that all run on their owner.
    #[must_use]
    pub fn new(view: Arc<dyn ControlView>) -> Self {
        Self::placing(view, Placements::default())
    }

    /// A router over `view`, for grains placed by `placements`.
    #[must_use]
    pub fn placing(view: Arc<dyn ControlView>, placements: Placements) -> Self {
        Self {
            view,
            placements: Arc::new(placements),
        }
    }

    /// The route to `id`; `None` before the cluster is bootstrapped.
    #[must_use]
    pub fn route(&self, id: &GrainId) -> Option<Route> {
        let state = self.view.current();
        Some(Route::new(&state, state.shard_of(id)?))
    }

    /// Whether `owner` accepts calls of `interface` at `version`, as far as the control
    /// state says (issue #123); `true` when it stated nothing, as a node on an older build.
    #[must_use]
    pub fn accepts(&self, owner: NodeId, interface: InterfaceId, version: u16) -> bool {
        self.view
            .current()
            .versions(owner, interface)
            .is_none_or(|versions| versions.accepts(version))
    }

    /// The Epoch of the grant node `local` holds for `grain`, if still valid ([`Placements`]).
    pub(crate) fn granted(&self, grain: &GrainId, local: NodeId) -> Option<(Epoch, u64)> {
        let route = self.route(grain)?;
        self.placements
            .granted(grain, &route, &self.view.current(), local)
    }

    /// Note what changed in the current table for placement, as node `local`
    /// ([`Placements`]). Call it on every table change.
    pub fn observe(&self, local: NodeId) {
        self.placements.observe(&self.view.current(), local);
    }

    /// The version of this node's table: the log index of the last command applied.
    #[must_use]
    pub fn current_version(&self) -> u64 {
        self.view.current().last_applied()
    }

    /// Wait until this node has applied table version `version`, which a receiver reported,
    /// then return the route to `id` from the current state, which may be newer still. Returns at
    /// once if the node already has.
    ///
    /// The wait has no bound of its own: a node cut off from the leader may never apply the
    /// version. Run it under the call's deadline (`Config::call_timeout`, ADR 0006), whose
    /// expiry drops this future.
    pub async fn refresh(&self, id: &GrainId, version: u64) -> Option<Route> {
        if self.view.current().last_applied() < version {
            self.view.applied_past(version.saturating_sub(1)).await;
        }

        self.route(id)
    }
}
