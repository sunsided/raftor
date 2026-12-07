//! [`Placements`]: where grains of a non-owner [`Placement`] run (issue #127).
//!
//! The Shard Owner is the directory of its shard. A call to such a grain goes to the owner,
//! which either runs it itself or answers with the node it placed the grain on
//! ([`Response::Placed`]); the caller then sends the call there, granted. The node holding
//! the grant runs the grain while the grant's shard keeps its Epoch, is not moving, and the
//! node itself is active; the host's `retire_moved` retires it otherwise.
//!
//! The directory lives in memory only. Every change that can lose it gives the shard a new
//! Epoch, which voids every grant made under the old one: a Handoff, a crash
//! reassignment, and a restart of the owner, which commits [`Command::Renew`] before it
//! places anything. A node that has not yet applied the new Epoch may still run the grain,
//! so the owner places a grain only once [`Placements::wait`] has passed since it first saw
//! the shard's Epoch, and moves a grain off a node that stopped being active only once the
//! wait has passed since it first saw that. With the wait at least the lease plus its clock
//! drift, a node that missed the change has fenced itself by then.
//!
//! shortcut: grants and directory entries stay until their Epoch changes; neither is pruned
//! when an activation deactivates, so both grow with the grains ever placed. Prune them on
//! deactivation if that matters.
//!
//! [`Response::Placed`]: raftor_domain::remote::Response::Placed
//! [`Command::Renew`]: raftor_domain::control::Command::Renew

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainTypeId;
use raftor_domain::control::ControlState;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_domain::remote::Placement;
use raftor_rt::Instant;

use crate::Route;

/// The placement of each grain type, and what this node knows of placed grains.
#[derive(Debug, Default)]
pub struct Placements {
    /// The placement of each registered grain type; a type not listed is
    /// [`Placement::Owner`].
    types: HashMap<GrainTypeId, Placement>,
    /// How long the owner waits after an Epoch change, or after a host stopped being
    /// active, before it places a grain anew.
    wait: Duration,
    /// The incarnation this node drew at its start; while the control state lists another
    /// one for it, its shards still carry the Epochs of its earlier run, and it places
    /// nothing. `None` for a node whose earlier runs placed nothing it could have lost.
    incarnation: Option<u64>,
    /// Grants and the directory.
    book: Mutex<Book>,
}

/// What a node knows of placed grains.
#[derive(Debug, Default)]
struct Book {
    /// The grains this node runs, each with the route it was placed under.
    grants: HashMap<GrainId, Route>,
    /// Where each grain of the shards this node owns runs, with the Epoch it was placed
    /// under; an entry of another Epoch is void.
    directory: HashMap<GrainId, (NodeId, Epoch)>,
    /// For each shard, by first hash, the Epoch this node last saw and when it first did.
    seen: HashMap<u64, (Epoch, Instant)>,
    /// When this node first saw each host of a directory entry not active.
    gone: HashMap<NodeId, Instant>,
}

/// What the Shard Owner does with a call to a grain it places.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Run it here: this node holds the grant now.
    Here,
    /// Send the caller to that node.
    There(NodeId),
    /// Decide again after that long.
    Wait(Duration),
    /// Decide again once this node applied a newer table: it has not renewed its shards
    /// since it started.
    Renewing,
}

impl Placements {
    /// Grains of `types` placed by their placement; the owner waits `wait` after an Epoch
    /// change before it places one. A node that restarts with the directory lost passes
    /// the `incarnation` it commits at start ([`Command::Renew`]).
    ///
    /// [`Command::Renew`]: raftor_domain::control::Command::Renew
    #[must_use]
    pub fn new(
        types: HashMap<GrainTypeId, Placement>,
        wait: Duration,
        incarnation: Option<u64>,
    ) -> Self {
        Self {
            types,
            wait,
            incarnation,
            book: Mutex::default(),
        }
    }

    /// The placement of `grain`'s type.
    pub(crate) fn of(&self, grain: &GrainId) -> Placement {
        self.types.get(&grain.type_id).copied().unwrap_or_default()
    }

    /// The Epoch of the grant node `local` holds for `grain`, if it is still valid on
    /// `state` under `route`: same shard, same Epoch, not moving, and `local` active.
    pub(crate) fn granted(
        &self,
        grain: &GrainId,
        route: &Route,
        state: &ControlState,
        local: NodeId,
    ) -> Option<Epoch> {
        let grant = *self.lock().grants.get(grain)?;
        let valid = grant.shard == route.shard
            && grant.epoch == route.epoch
            && route.moving_to.is_none()
            && state.status(local) == Some(Status::Active);

        valid.then_some(grant.epoch)
    }

    /// Record that this node runs `grain`, placed under `route`.
    pub(crate) fn grant(&self, grain: &GrainId, route: Route) {
        self.lock().grants.insert(grain.clone(), route);
    }

    /// Where node `local`, owning `grain`'s shard under `route` in `state`, runs a call to
    /// it from node `from` at `now`.
    pub(crate) fn decide(
        &self,
        grain: &GrainId,
        route: Route,
        from: NodeId,
        state: &ControlState,
        now: Instant,
    ) -> Decision {
        let local = route.owner;
        if self
            .incarnation
            .is_some_and(|incarnation| state.incarnation(local) != Some(incarnation))
        {
            return Decision::Renewing;
        }

        let mut book = self.lock();
        let placed = book
            .directory
            .get(grain)
            .filter(|(_, epoch)| *epoch == route.epoch)
            .map(|(node, _)| *node);
        if let Some(node) = placed {
            if node == local {
                book.grants.insert(grain.clone(), route);
                return Decision::Here;
            }

            if state.status(node) == Some(Status::Active) {
                book.gone.remove(&node);
                return Decision::There(node);
            }

            let left = self.left(*book.gone.entry(node).or_insert(now), now);
            if !left.is_zero() {
                return Decision::Wait(left);
            }
        }

        let seen = book.seen.entry(route.shard).or_insert((route.epoch, now));
        if seen.0 != route.epoch {
            *seen = (route.epoch, now);
        }
        let left = self.left(seen.1, now);
        if !left.is_zero() {
            return Decision::Wait(left);
        }

        let node = self.target(grain, from, local, state);
        book.directory.insert(grain.clone(), (node, route.epoch));
        if node != local {
            return Decision::There(node);
        }

        book.grants.insert(grain.clone(), route);
        Decision::Here
    }

    /// The node to place `grain` on, for a call from `from` to owner `local`: the caller
    /// for [`Placement::PreferLocal`] if it is active and at least as new as the owner,
    /// else the owner.
    fn target(&self, grain: &GrainId, from: NodeId, local: NodeId, state: &ControlState) -> NodeId {
        let near = self.of(grain) == Placement::PreferLocal
            && state.status(from) == Some(Status::Active)
            && state.at_least_as_new(from, local);

        if near { from } else { local }
    }

    /// What is left at `now` of the wait that started at `since`.
    fn left(&self, since: Instant, now: Instant) -> Duration {
        self.wait
            .saturating_sub(now.saturating_duration_since(since))
    }

    /// The book. A panic while it was held leaves it whole, so a poisoned lock is used as
    /// is.
    fn lock(&self) -> std::sync::MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
