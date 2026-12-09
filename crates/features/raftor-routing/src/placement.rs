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
//! Each wait starts when this node applied the change ([`Placements::observe`], on every
//! table change), not at the next call. For a shard handed to this node, it starts when
//! this node first saw the shard moving here: from then on every node refuses the shard's
//! grants, so with a drain period at least the wait, the new owner places at once.
//!
//! Grants and directory entries that a new Epoch voided are dropped at the next table
//! change, and so are the sightings of shards this node no longer owns. When a placed
//! activation goes for being idle, its host tells the owner ([`Op::Idle`]); the owner
//! holds calls to the grain as for a move, asks the host to give the placement up
//! ([`Op::Forget`]), and drops the entry once it did. The host refuses while an
//! activation of the grain runs there.
//!
//! A host refuses a late granted request of a placement it gave up: a late request has no
//! time bound, so the refusal cannot expire. The host keeps an exact floor per grain it
//! gave up, up to [`FLOORS`] of them. Past that, it folds them into one watermark per
//! assignment Epoch and refuses every generation at or below it, except the grant it holds
//! (issue #141). A refusal can thus hit a live placement that the host never took; the
//! caller then names the refused generation to the owner, which places the grain anew on
//! the same host ([`Placements::replace`]).
//!
//! [`Op::Idle`]: raftor_domain::remote::Op::Idle
//! [`Op::Forget`]: raftor_domain::remote::Op::Forget
//!
//! [`Response::Placed`]: raftor_domain::remote::Response::Placed
//! [`Command::Renew`]: raftor_domain::control::Command::Renew

use std::collections::HashMap;
use std::collections::HashSet;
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
use raftor_rt::RuntimeRef;

use crate::Route;
use crate::placement::directory::Directory;

mod directory;

/// How often a call to a grain being moved asks again whether the move ended.
const MOVE_POLL: Duration = Duration::from_millis(10);

/// The placement of each grain type, and what this node knows of placed grains.
#[derive(Default)]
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
    /// Time, for decisions made without a call; `None` where every type runs on its
    /// owner.
    clock: Option<RuntimeRef>,
    /// The most exact floors the host keeps; `None` for [`FLOORS`].
    floor_cap: Option<usize>,
    /// Grants and the directory.
    book: Mutex<Book>,
    /// Where calls from this node last found placed grains of shards it does not own
    /// ([`Placements::hint`]).
    hints: Mutex<HashMap<GrainId, Hint>>,
}

/// The most exact floors a host keeps before it folds them into watermarks
/// ([`Placements::floors`] to change it).
///
/// A floor costs a grain id and two words, so 4096 of them take a few hundred KiB with
/// long keys. Below the cap a refusal is exact and costs no extra round trip. A host
/// passes it only when that many grains go idle or move away under one assignment Epoch.
pub const FLOORS: usize = 4096;

/// The most placements a node remembers for its calls; when full, it forgets them all.
///
/// shortcut: forgets everything at the cap instead of the least recently used, which is
/// enough while one node calls fewer placed grains than this.
const HINTS: usize = 65_536;

/// Where a caller last found a placed grain: the owner's answer, under the route it was
/// sent under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Hint {
    /// The Epoch the grain's shard was assigned under then ([`Route::assigned`]).
    assigned: Epoch,
    /// The caller's table version then. A cached call carries it, so that a host that
    /// restarted since refuses it as a request from before its renewal.
    pub(crate) table_version: u64,
    /// The node the owner placed the grain on.
    pub(crate) node: NodeId,
    /// The generation of that placement.
    pub(crate) generation: u64,
}

/// What a node knows of placed grains.
#[derive(Debug, Default)]
struct Book {
    /// The grains this node runs, each with the route and the generation it was placed
    /// under.
    grants: HashMap<GrainId, (Route, u64)>,
    /// For each grain this node released ([`Placements::release`]), the assignment Epoch and
    /// the generation of that placement: a granted request of that generation or an older one
    /// is refused, so a caller that learned of the old placement cannot bring it back. At
    /// most the cap; past it, they fold into `watermarks`.
    floors: HashMap<GrainId, (Epoch, u64)>,
    /// For each assignment Epoch, the highest generation of the floors folded under it: a
    /// granted request of that Epoch at or below it is refused, unless this node holds that
    /// exact grant. It never goes down within its Epoch.
    watermarks: HashMap<Epoch, u64>,
    /// The assignment Epochs of the shards in the table last noted ([`Placements::note`]);
    /// `None` before. A floor of another Epoch is never set: no request of it is taken any
    /// more, and an Epoch never comes back.
    live: Option<HashSet<Epoch>>,
    /// The table version at which this node saw its own renewal; a granted request sent
    /// from an older table may stem from its earlier run and is refused. `None` before.
    renewed_at: Option<u64>,
    /// Where each grain of the shards this node owns runs, with the assignment Epoch and
    /// generation it was placed under; an entry of another assignment Epoch is void.
    directory: Directory,
    /// The grains whose activation this node, as owner, is moving ([`Placements::begin_move`]);
    /// calls to them wait.
    moving: HashSet<GrainId>,
    /// The generation the next placement gets.
    next_generation: u64,
    /// For each assignment Epoch of a shard this node owns, when this node first saw it.
    /// Splits keep the assignment Epoch, so the halves share their parent's wait.
    seen: HashMap<Epoch, Instant>,
    /// For each shard moving to this node, by first hash, the Epoch it moves under and
    /// when this node first saw it moving here under that Epoch. From then on no grant of
    /// the shard is valid anywhere, so the wait for the Epoch this node takes it under
    /// starts then (issue #141). This node may miss table states in between, so a move
    /// under another Epoch is a new one.
    incoming: HashMap<u64, (Epoch, Instant)>,
    /// When this node first saw each host of a directory entry not active.
    gone: HashMap<NodeId, Instant>,
}

/// A move of a grain's activation under way ([`Placements::begin_move`]). Dropped without
/// [`Move::finish`], as when the request that asked for it is cancelled, it places the
/// grain under a new generation on its source, or on its target once the source released
/// it ([`Move::released`]); either node accepts the new generation.
pub(crate) struct Move<'a> {
    /// The owner's placements.
    placements: &'a Placements,
    /// The grain that moves.
    grain: GrainId,
    /// The route the owner moves it under.
    route: Route,
    /// The node it runs on if the move ends without [`Move::finish`]: its source, until
    /// that released it.
    source: NodeId,
    /// The generation it runs there under.
    generation: u64,
    /// Whether the move ended.
    done: bool,
}

impl Move<'_> {
    /// The node the grain runs on, and the generation it runs there under.
    pub(crate) fn source(&self) -> (NodeId, u64) {
        (self.source, self.generation)
    }

    /// Note that the source released the grain for `to`: from now on a move that ends
    /// without [`Move::finish`] places it on `to`, which may already run it.
    pub(crate) fn released(&mut self, to: NodeId) {
        self.source = to;
    }

    /// End the move: the grain runs on `node` under `generation`, and the calls that waited
    /// go there.
    pub(crate) fn finish(mut self, node: NodeId, generation: u64) {
        self.placements
            .finish_move(&self.grain, self.route, node, generation);
        self.done = true;
    }

    /// End the move with the grain placed nowhere, as its source gave the placement up:
    /// the calls that waited place it anew.
    pub(crate) fn forget(mut self) {
        let mut book = self.placements.lock();
        book.directory.remove(&self.grain);
        if self.source == self.route.owner {
            book.grants.remove(&self.grain);
        }
        book.moving.remove(&self.grain);
        self.done = true;
    }

    /// End the move with the grain where it ran, under the same generation, as its source
    /// refused to give it up and so still holds that placement.
    pub(crate) fn cancel(mut self) {
        self.placements.lock().moving.remove(&self.grain);
        self.done = true;
    }
}

impl Drop for Move<'_> {
    fn drop(&mut self) {
        if !self.done {
            let generation = self.placements.next_generation();
            self.placements
                .finish_move(&self.grain, self.route, self.source, generation);
        }
    }
}

/// What the Shard Owner does with a call to a grain it places.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Run it here: this node holds the grant now.
    Here,
    /// Send the caller to that node, under that generation.
    There(NodeId, u64),
    /// Decide again after that long.
    Wait(Duration),
    /// Decide again once this node applied a newer table: it has not renewed its shards
    /// since it started.
    Renewing,
}

impl Placements {
    /// Grains of `types` placed by their placement; the owner waits `wait` after an Epoch
    /// change before it places one, as `clock` tells. A node that restarts with the
    /// directory lost passes the `incarnation` it commits at start ([`Command::Renew`]).
    ///
    /// [`Command::Renew`]: raftor_domain::control::Command::Renew
    #[must_use]
    pub fn new(
        types: HashMap<GrainTypeId, Placement>,
        wait: Duration,
        incarnation: Option<u64>,
        clock: RuntimeRef,
    ) -> Self {
        Self {
            types,
            wait,
            incarnation,
            clock: Some(clock),
            floor_cap: None,
            book: Mutex::default(),
            hints: Mutex::default(),
        }
    }

    /// Keep at most `cap` exact floors, instead of [`FLOORS`], before folding them into
    /// watermarks; 0 keeps watermarks only. A lower cap refuses more live placements, each
    /// of which costs its caller one more round trip to the owner.
    #[must_use]
    pub fn floors(mut self, cap: usize) -> Self {
        self.floor_cap = Some(cap);
        self
    }

    /// Whether node `local`, owning `grain`'s shard under `route` in `state`, places the
    /// grain on itself now, for a run without a call ([`Remote::claim`]).
    ///
    /// [`Remote::claim`]: raftor_domain::remote::Remote::claim
    pub(crate) fn claim(&self, grain: &GrainId, route: Route, state: &ControlState) -> bool {
        let Some(clock) = &self.clock else {
            return false;
        };

        self.claim_at(grain, route, state, clock.read())
    }

    /// [`Placements::claim`] at `now`.
    fn claim_at(&self, grain: &GrainId, route: Route, state: &ControlState, now: Instant) -> bool {
        self.place(grain, route, None, state, now) == Decision::Here
    }

    /// How long the owner waits after an Epoch change before it places a grain.
    pub(crate) fn wait(&self) -> Duration {
        self.wait
    }

    /// The placement of `grain`'s type.
    pub(crate) fn of(&self, grain: &GrainId) -> Placement {
        self.types.get(&grain.type_id).copied().unwrap_or_default()
    }

    /// The Epoch and generation of the grant node `local` holds for `grain`, read together,
    /// if it is still valid on
    /// `state` under `route`: same assignment Epoch, so splits since keep it (issue #160),
    /// not moving, and `local` active or
    /// the owner. A leaving owner keeps running its grains until their shard's Handoff
    /// begins, as it does for grains of [`Placement::Owner`].
    pub(crate) fn granted(
        &self,
        grain: &GrainId,
        route: &Route,
        state: &ControlState,
        local: NodeId,
    ) -> Option<(Epoch, u64)> {
        let (grant, generation) = *self.lock().grants.get(grain)?;
        let valid = grant.assigned == route.assigned
            && route.moving_to.is_none()
            && (route.owner == local || state.status(local) == Some(Status::Active));

        valid.then_some((grant.epoch, generation))
    }

    /// Note in `book` the first table `state` that shows the renewal of node `local`.
    /// shortcut: that is the first table this node saw its renewal in, not the one that
    /// applied it, so it refuses some granted calls it could run; their caller retries
    /// along the newer table.
    fn renewed(&self, book: &mut Book, state: &ControlState, local: NodeId) {
        if book.renewed_at.is_none()
            && self.incarnation.is_some()
            && state.incarnation(local) == self.incarnation
        {
            book.renewed_at = Some(state.last_applied());
        }
    }

    /// Record that node `local` runs `grain`, placed under `route` and `generation`, as a
    /// granted request sent from table `table_version` asks, unless that placement is
    /// stale: the request may stem from before this node restarted, as `state` tells, or
    /// this node does not hold that exact grant and its floor or watermark refuses the
    /// generation ([`Book::refuses`]). Returns whether it holds the grant now.
    pub(crate) fn accept(
        &self,
        grain: &GrainId,
        route: Route,
        generation: u64,
        table_version: u64,
        state: &ControlState,
        local: NodeId,
    ) -> bool {
        let mut book = self.lock();
        self.renewed(&mut book, state, local);
        let restarted = self.incarnation.is_some()
            && book
                .renewed_at
                .is_none_or(|renewed| table_version < renewed);
        let held = book
            .grants
            .get(grain)
            .filter(|(held, _)| held.assigned == route.assigned)
            .map(|(_, held_generation)| *held_generation);
        let refused = held != Some(generation) && book.refuses(grain, route.assigned, generation);
        if restarted || refused {
            return false;
        }

        let newer = held.is_some_and(|held| held > generation);
        if !newer {
            book.grants.insert(grain.clone(), (route, generation));
        }

        true
    }

    /// Whether this node holds the grant of `grain` under `route`'s assignment Epoch, placed
    /// under `generation` or a newer one.
    pub(crate) fn holds(&self, grain: &GrainId, route: Route, generation: u64) -> bool {
        self.lock()
            .grants
            .get(grain)
            .is_some_and(|(held, held_generation)| {
                held.assigned == route.assigned && *held_generation >= generation
            })
    }

    /// Give up the grant of `grain` placed under `route` and `generation`, for a migration:
    /// from now on a granted request of that generation or an older one is refused.
    /// Returns `false` when this node holds a newer grant, which a late release must not
    /// stop.
    pub(crate) fn release(&self, grain: &GrainId, route: Route, generation: u64) -> bool {
        let mut book = self.lock();
        book.raise(grain, route.assigned, generation, self.floor_cap());
        let held = book.grants.get(grain).map(|(_, held)| *held);
        if held.is_some_and(|held| held > generation) {
            return false;
        }

        book.grants.remove(grain);
        true
    }

    /// Where node `local` may send a call to `grain` under `route` in `state` directly,
    /// granted, skipping the owner: the placement its last call found, if the shard keeps
    /// its Epoch and is not moving, and the node is another one and active. A host that
    /// replaced that placement since refuses the call, and the caller asks the owner.
    pub(crate) fn hint(
        &self,
        grain: &GrainId,
        route: &Route,
        state: &ControlState,
        local: NodeId,
    ) -> Option<Hint> {
        let hint = *self.hints().get(grain)?;
        let valid = hint.assigned == route.assigned
            && route.moving_to.is_none()
            && hint.node != local
            && state.status(hint.node) == Some(Status::Active);

        valid.then_some(hint)
    }

    /// Remember that the owner placed `grain` on `node` under `generation`, answering a
    /// call sent under `route`.
    pub(crate) fn remember(&self, grain: &GrainId, route: &Route, node: NodeId, generation: u64) {
        let mut hints = self.hints();
        if hints.len() >= HINTS {
            hints.clear();
        }
        let hint = Hint {
            assigned: route.assigned,
            table_version: route.table_version,
            node,
            generation,
        };
        hints.insert(grain.clone(), hint);
    }

    /// Forget where `grain` was placed, as its host no longer runs it there.
    pub(crate) fn forget_hint(&self, grain: &GrainId) {
        self.hints().remove(grain);
    }

    /// The remembered placements. A panic while they were held leaves them whole.
    fn hints(&self) -> std::sync::MutexGuard<'_, HashMap<GrainId, Hint>> {
        self.hints.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The grains node `local` runs for other owners, each with its owner: what it moves
    /// off before it leaves (issue #171).
    pub(crate) fn placed_here(&self, local: NodeId) -> Vec<(GrainId, NodeId)> {
        self.lock()
            .grants
            .iter()
            .filter(|(_, (route, _))| route.owner != local)
            .map(|(grain, (route, _))| (grain.clone(), route.owner))
            .collect()
    }

    /// The route and generation of this node's grant of `grain`, if it holds one.
    pub(crate) fn held(&self, grain: &GrainId) -> Option<(Route, u64)> {
        self.lock().grants.get(grain).copied()
    }

    /// Give up the grant of `grain` placed under `route` and `generation`, as the owner
    /// asks after an idle report, unless `active` finds an activation of it here: from
    /// then on a granted request of that generation or an older one is refused. Returns
    /// whether it was given up; `false` too when this node holds another grant.
    ///
    /// `active` runs without the book's lock. A granted request that arrives while it
    /// runs is refused as stale, and its sender retries through the owner.
    pub(crate) fn forget(
        &self,
        grain: &GrainId,
        route: Route,
        generation: u64,
        active: impl FnOnce() -> bool,
    ) -> bool {
        let prior = {
            let mut book = self.lock();
            let held = book.grants.get(grain).copied();
            if held.is_some_and(|(held, held_generation)| {
                held.assigned != route.assigned || held_generation != generation
            }) {
                return false;
            }

            let prior = book.floors.get(grain).copied();
            let floor = book.raise(grain, route.assigned, generation, self.floor_cap());
            book.grants.remove(grain);
            (prior, held, floor)
        };

        if !active() {
            return true;
        }

        let (prior, held, floor) = prior;
        let mut book = self.lock();
        // A floor folded in the meantime stays in its watermark, which never goes down.
        if book.floors.get(grain) == Some(&(route.assigned, floor)) {
            match prior {
                Some(prior) => book.floors.insert(grain.clone(), prior),
                None => book.floors.remove(grain),
            };
        }
        if let Some(held) = held {
            book.grants.entry(grain.clone()).or_insert(held);
        }

        false
    }

    /// Start moving the activation of `grain`, whose shard this node owns under `route`
    /// (issue #128): calls to it wait until the move ends ([`Move`]). `None` when a move of
    /// it is under way already, or the directory places it nowhere under `route`'s Epoch:
    /// its next call places it, after the wait and the renewal that guard a placement.
    pub(crate) fn begin_move(&self, grain: &GrainId, route: Route) -> Option<Move<'_>> {
        let mut book = self.lock();
        let (source, generation) = book
            .directory
            .get(grain)
            .filter(|(_, epoch, _)| *epoch == route.assigned)
            .map(|(node, _, generation)| (*node, *generation))?;
        book.moving.insert(grain.clone()).then(|| Move {
            placements: self,
            grain: grain.clone(),
            route,
            source,
            generation,
            done: false,
        })
    }

    /// Place `grain` anew on the same host, under a new generation, as its host refused a
    /// call granted under `refused` ([`Response::Stale`]). Node `route.owner` does it only
    /// if its directory still places the grain under `route`'s assignment Epoch and that
    /// generation on another node, the grain is not moving, and that node may host it as
    /// for a new placement ([`may_host`]) and was not seen gone since. Otherwise the owner
    /// decides as for any call. The running activation stays there, as for a move to its
    /// own source. It
    /// never places the grain on another node: the refusal may stem from a stale table, so
    /// the activation may still run where it was. Returns the host and the new generation.
    /// `refused` 0 names no placement, as generations start at 1.
    ///
    /// [`Response::Stale`]: raftor_domain::remote::Response::Stale
    pub(crate) fn replace(
        &self,
        grain: &GrainId,
        route: Route,
        refused: u64,
        state: &ControlState,
    ) -> Option<(NodeId, u64)> {
        // A route read before a table change may name an Epoch the shard left; it must not
        // seed a directory entry of that Epoch, which never comes back.
        let current = state
            .shard_of(grain)
            .is_some_and(|shard| state.assigned(shard) == route.assigned);
        if !current {
            return None;
        }
        let mut book = self.lock();
        let (node, ..) =
            book.directory
                .get(grain)
                .copied()
                .filter(|(node, epoch, generation)| {
                    *generation == refused
                        && *epoch == route.assigned
                        && *node != route.owner
                        && may_host(state, *node, route.owner)
                })?;
        if book.gone.contains_key(&node) {
            return None;
        }
        if book.moving.contains(grain) {
            return None;
        }

        let generation = Self::generation(&mut book);
        book.directory
            .insert(grain.clone(), (node, route.assigned, generation));

        Some((node, generation))
    }

    /// A generation newer than every placement so far, for a move to announce before it
    /// ends ([`Placements::finish_move`]).
    pub(crate) fn next_generation(&self) -> u64 {
        Self::generation(&mut self.lock())
    }

    /// End the move of `grain`: it runs on `node` under `route` and `generation`, and the
    /// calls that waited go there.
    fn finish_move(&self, grain: &GrainId, route: Route, node: NodeId, generation: u64) {
        let mut book = self.lock();
        book.directory
            .insert(grain.clone(), (node, route.assigned, generation));
        if node == route.owner {
            book.grants.insert(grain.clone(), (route, generation));
        }
        book.moving.remove(grain);
    }

    /// The generation the next placement after `book`'s last one gets.
    fn generation(book: &mut Book) -> u64 {
        book.next_generation = book.next_generation.saturating_add(1);
        book.next_generation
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
        self.place(grain, route, Some(from), state, now)
    }

    /// [`Placements::decide`] for a call from `from`, or for a claim by the owner when
    /// `None`, which places a new activation on the owner whatever the placement.
    fn place(
        &self,
        grain: &GrainId,
        route: Route,
        from: Option<NodeId>,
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
        if book.moving.contains(grain) {
            return Decision::Wait(MOVE_POLL);
        }

        let placed = book
            .directory
            .get(grain)
            .filter(|(_, epoch, _)| *epoch == route.assigned)
            .map(|(node, _, generation)| (*node, *generation));
        if let Some((node, generation)) = placed {
            if node == local {
                book.grants.insert(grain.clone(), (route, generation));
                return Decision::Here;
            }

            if state.status(node) == Some(Status::Active) {
                book.gone.remove(&node);
                return Decision::There(node, generation);
            }

            let left = self.left(*book.gone.entry(node).or_insert(now), now);
            if !left.is_zero() {
                return Decision::Wait(left);
            }
        }

        let seen = *book.seen.entry(route.assigned).or_insert(now);
        let left = self.left(seen, now);
        if !left.is_zero() {
            return Decision::Wait(left);
        }

        let node = from.map_or(local, |from| self.target(grain, from, local, state, &book));
        let generation = Self::generation(&mut book);
        book.directory
            .insert(grain.clone(), (node, route.assigned, generation));
        book.gone.remove(&node);
        if node != local {
            return Decision::There(node, generation);
        }

        book.grants.insert(grain.clone(), (route, generation));
        Decision::Here
    }

    /// The node to place `grain` on, for a call from `from` to owner `local`, which has
    /// placed `book`'s grains: the caller for [`Placement::PreferLocal`] if it may host,
    /// the host with the fewest grains for [`Placement::LeastLoaded`], else the owner.
    fn target(
        &self,
        grain: &GrainId,
        from: NodeId,
        local: NodeId,
        state: &ControlState,
        book: &Book,
    ) -> NodeId {
        let may_host = |node: NodeId| may_host(state, node, local);

        match self.of(grain) {
            Placement::PreferLocal if may_host(from) => from,
            // A short-lived host is a poor target for grains its callers did not create.
            Placement::LeastLoaded => least_loaded(local, state, book, |node| {
                may_host(node) && !state.is_ephemeral(node)
            }),
            _ => local,
        }
    }

    /// Note what changed in `state`, seen by node `local` now: the shards it owns whose
    /// Epoch changed, and the hosts of its directory that stopped or started being
    /// active. Call it on every table change, so that each wait starts when the change
    /// was applied, not at the next call; [`Placements::decide`] notes what it finds
    /// unnoted as a fallback.
    pub(crate) fn observe(&self, state: &ControlState, local: NodeId) {
        let Some(clock) = &self.clock else {
            return;
        };
        if self
            .types
            .values()
            .all(|placement| *placement == Placement::Owner)
        {
            return;
        }

        self.note(state, local, clock.read());
        self.prune_hints(state);
    }

    /// [`Placements::observe`] at `now`; also drops the grants and directory entries that a
    /// new Epoch voided.
    fn note(&self, state: &ControlState, local: NodeId, now: Instant) {
        let mut book = self.lock();
        book.prune(state);
        self.renewed(&mut book, state, local);

        for shard in state.shards() {
            if shard.owner != local {
                if shard.moving_to == Some(local) {
                    let since = book
                        .incoming
                        .entry(shard.first)
                        .or_insert((shard.epoch, now));
                    if since.0 != shard.epoch {
                        *since = (shard.epoch, now);
                    }
                } else {
                    book.incoming.remove(&shard.first);
                }
                continue;
            }

            let since = book
                .incoming
                .remove(&shard.first)
                .map_or(now, |(_, since)| since);
            book.seen.entry(state.assigned(shard)).or_insert(since);
        }
        book.incoming
            .retain(|first, _| state.shard(*first).is_some());

        book.seen.retain(|assigned, _| {
            state
                .shards()
                .any(|shard| shard.owner == local && state.assigned(shard) == *assigned)
        });
        // A host active again starts a fresh wait when it next goes.
        book.gone
            .retain(|node, _| state.status(*node) != Some(Status::Active));
        book.moving.retain(|grain| {
            state
                .shard_of(grain)
                .is_some_and(|shard| shard.owner == local)
        });
        let hosts: Vec<NodeId> = book.directory.hosts().collect();
        for host in hosts {
            if state.status(host) != Some(Status::Active) {
                book.gone.entry(host).or_insert(now);
            }
        }
    }

    /// Forget the placements remembered for calls whose shard changed in `state`.
    fn prune_hints(&self, state: &ControlState) {
        self.hints().retain(|grain, hint| {
            state
                .shard_of(grain)
                .is_some_and(|shard| state.assigned(shard) == hint.assigned)
        });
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

    /// The most exact floors the host keeps.
    fn floor_cap(&self) -> usize {
        self.floor_cap.unwrap_or(FLOORS)
    }
}

impl Book {
    /// Drop the grants, floors, watermarks and directory entries of an assignment Epoch
    /// that no shard in `state` has any more, and note the Epochs that it has.
    fn prune(&mut self, state: &ControlState) {
        let current = |grain: &GrainId, epoch: Epoch| {
            state
                .shard_of(grain)
                .is_some_and(|shard| state.assigned(shard) == epoch)
        };
        self.grants
            .retain(|grain, (route, _)| current(grain, route.assigned));
        self.floors
            .retain(|grain, (epoch, _)| current(grain, *epoch));
        self.directory
            .retain(|grain, (_, epoch, _)| current(grain, *epoch));
        let live: HashSet<Epoch> = state.shards().map(|shard| state.assigned(shard)).collect();
        self.watermarks.retain(|epoch, _| live.contains(epoch));
        self.live = Some(live);
    }

    /// Raise the floor of `grain` to `generation` under assignment Epoch `epoch`; a floor
    /// of another Epoch is replaced. Past `cap` floors, fold them all into watermarks.
    /// Returns the floor set. An Epoch the last table change dropped gets no floor: a
    /// release or forget that read its route before that change would leave one until the
    /// next change, and a fold would carry it into a watermark. No request of that Epoch
    /// is taken any more, so the floor would refuse nothing.
    fn raise(&mut self, grain: &GrainId, epoch: Epoch, generation: u64, cap: usize) -> u64 {
        let floor = self
            .floors
            .get(grain)
            .filter(|(floor_epoch, _)| *floor_epoch == epoch)
            .map_or(generation, |(_, floor)| (*floor).max(generation));
        if self
            .live
            .as_ref()
            .is_some_and(|live| !live.contains(&epoch))
        {
            return floor;
        }
        self.floors.insert(grain.clone(), (epoch, floor));
        if self.floors.len() > cap {
            self.fold();
        }

        floor
    }

    /// Fold every floor into the watermark of its Epoch, and drop the floors.
    ///
    /// Folding all at once needs no order among the floors, and each floor folds once, so
    /// the cost per floor stays constant. A watermark is at least each floor it took, so
    /// the host refuses all it refused before. It also refuses placements at or below it
    /// that it never took; their callers ask the owner to place them anew.
    fn fold(&mut self) {
        for (_, (epoch, floor)) in self.floors.drain() {
            let watermark = self.watermarks.entry(epoch).or_insert(0);
            *watermark = (*watermark).max(floor);
        }
    }

    /// Whether a granted request for `grain` under assignment Epoch `epoch` and
    /// `generation` is at or below the grain's floor or the Epoch's watermark.
    fn refuses(&self, grain: &GrainId, epoch: Epoch, generation: u64) -> bool {
        let floored = self
            .floors
            .get(grain)
            .is_some_and(|(floor_epoch, floor)| *floor_epoch == epoch && generation <= *floor);
        let watermarked = self
            .watermarks
            .get(&epoch)
            .is_some_and(|watermark| generation <= *watermark);

        floored || watermarked
    }
}

/// Whether node `node` may host a grain that node `local` places: it is active in `state`
/// and at least as new as `local` (issue #123).
fn may_host(state: &ControlState, node: NodeId, local: NodeId) -> bool {
    state.status(node) == Some(Status::Active) && state.at_least_as_new(node, local)
}

/// The node among `local` and the members of `state` that `may_host` that `book`'s
/// directory lists the fewest grains on; `local` wins a tie, then the lowest id.
fn least_loaded(
    local: NodeId,
    state: &ControlState,
    book: &Book,
    may_host: impl Fn(NodeId) -> bool,
) -> NodeId {
    let count = |node: NodeId| book.directory.load(node);

    // `members` iterates by ascending id, so on a tie the lowest id stays.
    state
        .members()
        .map(|(node, _)| node)
        .filter(|&node| node != local && may_host(node))
        .fold(local, |best, node| {
            if count(node) < count(best) {
                node
            } else {
                best
            }
        })
}

#[cfg(test)]
mod tests {
    //! The owner's decisions: when it waits, and where it places.

    use raftor_domain::GrainKey;
    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::Settings;
    use raftor_rt::MonotonicClock as _;
    use raftor_rt::TokioRuntime;

    use super::*;

    /// The wait after an Epoch change in these tests.
    const WAIT: Duration = Duration::from_secs(5);

    /// A cluster of nodes 1 to 3, node 1 owning every shard, after `more` commands.
    fn cluster(more: &[Command]) -> ControlState {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 1 },
        };
        let joins = [2, 3].map(|node| Command::Join { node: NodeId(node) });
        let commands = [bootstrap]
            .into_iter()
            .chain(joins)
            .chain(more.iter().cloned());
        for (index, command) in (1..).zip(commands) {
            state.apply(index, command).unwrap();
        }

        state
    }

    /// The grain of the tests, of type 9.
    fn grain() -> GrainId {
        GrainId::new(GrainTypeId(9), GrainKey::from_u64(1))
    }

    /// The route to [`grain`] in `state`.
    fn route(state: &ControlState) -> Route {
        Route::new(state, state.shard_of(&grain()).unwrap())
    }

    /// Placements of type 9 as `placement`, waiting [`WAIT`], for a node that drew
    /// `incarnation` if any.
    fn placements(placement: Placement, incarnation: Option<u64>) -> Placements {
        Placements::new(
            HashMap::from([(GrainTypeId(9), placement)]),
            WAIT,
            incarnation,
            std::sync::Arc::new(TokioRuntime::new()),
        )
    }

    /// The owner places nothing until the wait since it first saw the shard's Epoch has
    /// passed, and waits anew when the Epoch changes.
    #[test]
    fn waits_after_an_epoch_change() {
        let placements = placements(Placement::PreferLocal, None);
        let state = cluster(&[]);
        let start = TokioRuntime::new().read();
        let at = |secs| start.checked_add(Duration::from_secs(secs)).unwrap();
        let decide = |state: &ControlState, now| {
            placements.decide(&grain(), route(state), NodeId(2), state, now)
        };

        assert_eq!(decide(&state, start), Decision::Wait(WAIT));
        assert_eq!(
            decide(&state, at(4)),
            Decision::Wait(Duration::from_secs(1))
        );
        assert_eq!(decide(&state, at(5)), Decision::There(NodeId(2), 1));

        let renewed = cluster(&[Command::Renew {
            node: NodeId(1),
            incarnation: 1,
        }]);
        assert_eq!(
            decide(&renewed, at(6)),
            Decision::Wait(WAIT),
            "the entry is void"
        );
        assert_eq!(decide(&renewed, at(11)), Decision::There(NodeId(2), 2));
    }

    /// A grain of type 9 in the upper half of its shard in `state`, which a split moves to
    /// a shard with another first hash.
    fn upper(state: &ControlState) -> GrainId {
        (1..1_000)
            .map(|key| GrainId::new(GrainTypeId(9), GrainKey::from_u64(key)))
            .find(|grain| {
                let shard = state.shard_of(grain).unwrap();
                grain.shard_hash() > shard.split_point()
            })
            .unwrap()
    }

    /// A split during the wait leaves the rest of it to the upper half; it does not start
    /// it anew (issue #160).
    #[test]
    fn a_split_keeps_the_wait() {
        let placements = placements(Placement::PreferLocal, None);
        let state = cluster(&[]);
        let grain = upper(&state);
        let start = TokioRuntime::new().read();
        let at = |secs| start.checked_add(Duration::from_secs(secs)).unwrap();
        placements.note(&state, NodeId(1), start);

        let shard = state.shard_of(&grain).unwrap().first;
        let split = cluster(&[Command::Split { shard }]);
        placements.note(&split, NodeId(1), at(2));
        let decide = |now| {
            let route = Route::new(&split, split.shard_of(&grain).unwrap());
            placements.decide(&grain, route, NodeId(2), &split, now)
        };
        assert_eq!(decide(at(3)), Decision::Wait(Duration::from_secs(2)));
        assert_eq!(decide(at(5)), Decision::There(NodeId(2), 1));
    }

    /// A host keeps the floor of a grain it released through a split and a Handoff of the
    /// other half, so a late granted call of the released placement is still refused.
    #[test]
    fn a_split_keeps_the_floor() {
        let placements = placements(Placement::PreferLocal, None);
        let state = cluster(&[]);
        let grain = upper(&state);
        let accept = |state: &ControlState, generation| {
            let route = Route::new(state, state.shard_of(&grain).unwrap());
            placements.accept(&grain, route, generation, 0, state, NodeId(2))
        };
        assert!(accept(&state, 3));
        let route = Route::new(&state, state.shard_of(&grain).unwrap());
        assert!(placements.release(&grain, route, 3));

        let shard = route.shard;
        let moved = cluster(&[
            Command::Split { shard },
            Command::BeginHandoff {
                shard,
                to: NodeId(3),
            },
            Command::CompleteHandoff { shard },
        ]);
        assert_ne!(moved.shard_of(&grain).unwrap().first, shard);
        placements.note(&moved, NodeId(2), TokioRuntime::new().read());
        assert!(!accept(&moved, 3), "the released placement");
        assert!(accept(&moved, 4), "a newer placement");
    }

    /// A grain placed near its caller runs on an ephemeral member, but least-loaded
    /// placement never picks one (issue #169).
    #[test]
    fn least_loaded_skips_an_ephemeral_member() {
        let state = cluster(&[Command::JoinEphemeral { node: NodeId(4) }]);
        let start = TokioRuntime::new().read();
        let later = start.checked_add(WAIT).unwrap();
        let place = |placements: &Placements, key| {
            placements.note(&state, NodeId(1), start);
            let grain = GrainId::new(GrainTypeId(9), GrainKey::from_u64(key));
            let route = Route::new(&state, state.shard_of(&grain).unwrap());
            match placements.decide(&grain, route, NodeId(4), &state, later) {
                Decision::Here => 1,
                Decision::There(node, _) => node.0,
                other => panic!("{other:?}"),
            }
        };

        let near = placements(Placement::PreferLocal, None);
        assert_eq!(place(&near, 1), 4, "near its caller");
        let spread = placements(Placement::LeastLoaded, None);
        let hosts: Vec<u64> = (1..=6).map(|key| place(&spread, key)).collect();
        assert_eq!(hosts, [1, 2, 3, 1, 2, 3]);
    }

    /// A table change noted on arrival starts the wait then, not at the next call.
    #[test]
    fn the_wait_starts_when_the_change_is_noted() {
        let placements = placements(Placement::PreferLocal, None);
        let start = TokioRuntime::new().read();
        let state = cluster(&[]);
        placements.note(&state, NodeId(1), start);

        let later = start.checked_add(WAIT).unwrap();
        let decided = placements.decide(&grain(), route(&state), NodeId(2), &state, later);
        assert_eq!(decided, Decision::There(NodeId(2), 1));
    }

    /// A grain on a host that stopped being active moves only once the wait since that was
    /// first seen has passed.
    #[test]
    fn waits_before_moving_off_a_host_gone() {
        let placements = placements(Placement::PreferLocal, None);
        let start = TokioRuntime::new().read();
        let at = |secs| start.checked_add(Duration::from_secs(secs)).unwrap();
        let state = cluster(&[]);
        let decide = |state: &ControlState, from, now| {
            placements.decide(&grain(), route(state), NodeId(from), state, now)
        };
        assert_eq!(decide(&state, 2, at(0)), Decision::Wait(WAIT));
        assert_eq!(decide(&state, 2, at(5)), Decision::There(NodeId(2), 1));

        let gone = cluster(&[Command::Drain { node: NodeId(2) }]);
        assert_eq!(decide(&gone, 3, at(10)), Decision::Wait(WAIT));
        assert_eq!(decide(&gone, 3, at(15)), Decision::There(NodeId(3), 2));
        assert_eq!(
            decide(&gone, 2, at(16)),
            Decision::There(NodeId(3), 2),
            "it stays"
        );
    }

    /// The caller gets the grain only if the type prefers it and the caller is active;
    /// otherwise the owner keeps it.
    #[test]
    fn places_near_the_caller_only_when_it_may() {
        let start = TokioRuntime::new().read();
        let later = start.checked_add(WAIT).unwrap();
        let leaving = cluster(&[Command::Drain { node: NodeId(2) }]);
        let state = cluster(&[]);
        let cases = [
            (
                Placement::PreferLocal,
                &state,
                Decision::There(NodeId(2), 1),
            ),
            (Placement::Owner, &state, Decision::Here),
            (Placement::PreferLocal, &leaving, Decision::Here),
        ];

        for (placement, state, expected) in cases {
            let placements = placements(placement, None);
            let route = route(state);
            assert_eq!(
                placements.decide(&grain(), route, NodeId(2), state, start),
                Decision::Wait(WAIT)
            );
            let decided = placements.decide(&grain(), route, NodeId(2), state, later);
            assert_eq!(decided, expected, "{placement:?}");
        }
    }

    /// Grains of a [`Placement::LeastLoaded`] type go to the host the owner placed the
    /// fewest on, the owner first on a tie, then the lowest id; a node that is not active
    /// gets none.
    #[test]
    fn least_loaded_spreads_over_the_active_hosts() {
        let start = TokioRuntime::new().read();
        let later = start.checked_add(WAIT).unwrap();
        let place = |state: &ControlState| {
            let placements = placements(Placement::LeastLoaded, None);
            placements.note(state, NodeId(1), start);
            (1..=6)
                .map(|key| {
                    let grain = GrainId::new(GrainTypeId(9), GrainKey::from_u64(key));
                    let shard = state.shard_of(&grain).unwrap();
                    let route = Route::new(state, shard);
                    match placements.decide(&grain, route, NodeId(3), state, later) {
                        Decision::Here => 1,
                        Decision::There(node, _) => node.0,
                        other => panic!("{other:?}"),
                    }
                })
                .collect::<Vec<_>>()
        };

        assert_eq!(place(&cluster(&[])), [1, 2, 3, 1, 2, 3]);
        let drained = cluster(&[Command::Drain { node: NodeId(2) }]);
        assert_eq!(place(&drained), [1, 3, 1, 3, 1, 3]);
    }

    /// A claim places a least-loaded grain on the owner, though another node holds fewer
    /// of its grains: a run without a call, such as a due reminder, has nowhere else to go.
    #[test]
    fn a_claim_places_a_least_loaded_grain_on_the_owner() {
        let placements = placements(Placement::LeastLoaded, None);
        let state = cluster(&[]);
        let later = TokioRuntime::new().read();
        placements.note(&state, NodeId(1), later);
        let later = later.checked_add(WAIT).unwrap();
        let first = placements.decide(&grain(), route(&state), NodeId(1), &state, later);
        assert_eq!(first, Decision::Here, "the owner wins the tie");

        let other = GrainId::new(GrainTypeId(9), GrainKey::from_u64(2));
        let shard = state.shard_of(&other).unwrap();
        let route = Route::new(&state, shard);
        assert!(placements.claim_at(&other, route, &state, later));
        assert_eq!(
            placements.lock().directory.get(&other).unwrap().0,
            NodeId(1)
        );
    }

    /// A host that gave a placement up refuses a late granted request of it; one that
    /// finds the grain active again keeps it; one asked about another placement refuses.
    #[test]
    fn forgetting_a_placement_refuses_it_later() {
        let state = cluster(&[]);
        let accept = |placements: &Placements, generation| {
            placements.accept(&grain(), route(&state), generation, 0, &state, NodeId(2))
        };

        let forgot = placements(Placement::PreferLocal, None);
        assert!(accept(&forgot, 3));
        assert!(forgot.forget(&grain(), route(&state), 3, || false));
        assert_eq!(forgot.held(&grain()), None);
        assert!(!accept(&forgot, 3), "a late granted request");
        assert!(accept(&forgot, 4), "a newer placement");

        let busy = placements(Placement::PreferLocal, None);
        assert!(accept(&busy, 3));
        assert!(!busy.forget(&grain(), route(&state), 3, || true));
        assert_eq!(
            busy.held(&grain()).map(|(_, generation)| generation),
            Some(3)
        );
        assert!(accept(&busy, 3), "the placement stays");

        let other = placements(Placement::PreferLocal, None);
        assert!(accept(&other, 5));
        assert!(!other.forget(&grain(), route(&state), 3, || false));
        assert!(accept(&other, 5), "the newer grant stays");
    }

    /// While the owner retires an idle grain, calls to it wait; once it forgot the
    /// placement, the next call places the grain anew, and a refused retire keeps it.
    #[test]
    fn a_retired_placement_is_placed_anew() {
        let placements = placements(Placement::PreferLocal, None);
        let state = cluster(&[]);
        let start = TokioRuntime::new().read();
        placements.note(&state, NodeId(1), start);
        let later = start.checked_add(WAIT).unwrap();
        let decide = |from| placements.decide(&grain(), route(&state), NodeId(from), &state, later);
        assert_eq!(decide(2), Decision::There(NodeId(2), 1));

        let refused = placements.begin_move(&grain(), route(&state)).unwrap();
        assert_eq!(decide(3), Decision::Wait(MOVE_POLL));
        refused.cancel();
        assert_eq!(decide(3), Decision::There(NodeId(2), 1), "same generation");

        let retired = placements.begin_move(&grain(), route(&state)).unwrap();
        assert_eq!(retired.source(), (NodeId(2), 1));
        assert_eq!(decide(3), Decision::Wait(MOVE_POLL));
        retired.forget();
        assert_eq!(decide(3), Decision::There(NodeId(3), 2), "placed anew");
    }

    /// A node handed a shard starts its wait when it first saw the shard moving to it, so
    /// after a drain as long as the wait it places at once; a shard it took without a
    /// Handoff waits in full.
    #[test]
    fn the_wait_after_a_handoff_starts_when_the_shard_began_moving() {
        let start = TokioRuntime::new().read();
        let at = |secs| start.checked_add(Duration::from_secs(secs)).unwrap();
        let shard = route(&cluster(&[])).shard;
        let begin = Command::BeginHandoff {
            shard,
            to: NodeId(2),
        };
        let moving = cluster(std::slice::from_ref(&begin));
        let handed = cluster(&[begin, Command::CompleteHandoff { shard }]);
        let assigned = cluster(&[Command::Assign {
            shard,
            owner: NodeId(2),
        }]);
        let decide = |placements: &Placements, state: &ControlState, now| {
            placements.decide(&grain(), route(state), NodeId(3), state, now)
        };

        let handed_off = placements(Placement::PreferLocal, None);
        handed_off.note(&moving, NodeId(2), at(0));
        handed_off.note(&handed, NodeId(2), at(5));
        assert_eq!(
            decide(&handed_off, &handed, at(5)),
            Decision::There(NodeId(3), 1)
        );

        let short = placements(Placement::PreferLocal, None);
        short.note(&moving, NodeId(2), at(0));
        short.note(&handed, NodeId(2), at(2));
        assert_eq!(
            decide(&short, &handed, at(2)),
            Decision::Wait(Duration::from_secs(3)),
            "a short drain leaves the rest of the wait"
        );

        let taken = placements(Placement::PreferLocal, None);
        taken.note(&assigned, NodeId(2), at(5));
        assert_eq!(decide(&taken, &assigned, at(5)), Decision::Wait(WAIT));
    }

    /// A second move of a shard to this node, under another Epoch, starts its own wait,
    /// though this node missed the table in which the first one ended.
    #[test]
    fn a_later_move_under_another_epoch_waits_anew() {
        let start = TokioRuntime::new().read();
        let at = |secs| start.checked_add(Duration::from_secs(secs)).unwrap();
        let shard = route(&cluster(&[])).shard;
        let moving = cluster(&[Command::BeginHandoff {
            shard,
            to: NodeId(2),
        }]);
        let decide = |placements: &Placements, state: &ControlState, now| {
            placements.decide(&grain(), route(state), NodeId(3), state, now)
        };

        let again = cluster(&[
            Command::Assign {
                shard,
                owner: NodeId(3),
            },
            Command::BeginHandoff {
                shard,
                to: NodeId(2),
            },
        ]);
        let again_handed = cluster(&[
            Command::Assign {
                shard,
                owner: NodeId(3),
            },
            Command::BeginHandoff {
                shard,
                to: NodeId(2),
            },
            Command::CompleteHandoff { shard },
        ]);
        let missed = placements(Placement::PreferLocal, None);
        missed.note(&moving, NodeId(2), at(0));
        missed.note(&again, NodeId(2), at(10));
        missed.note(&again_handed, NodeId(2), at(12));
        assert_eq!(
            decide(&missed, &again_handed, at(12)),
            Decision::Wait(Duration::from_secs(3)),
            "a second move under another Epoch, its first unseen end missed, starts anew"
        );
    }

    /// A restarted owner places nothing until the control state lists its incarnation.
    #[test]
    fn a_restarted_owner_waits_for_its_renewal() {
        let placements = placements(Placement::PreferLocal, Some(7));
        let now = TokioRuntime::new().read();
        let earlier = cluster(&[Command::Renew {
            node: NodeId(1),
            incarnation: 6,
        }]);
        let decided = placements.decide(&grain(), route(&earlier), NodeId(2), &earlier, now);
        assert_eq!(decided, Decision::Renewing);

        let renewed = cluster(&[Command::Renew {
            node: NodeId(1),
            incarnation: 7,
        }]);
        let decided = placements.decide(&grain(), route(&renewed), NodeId(2), &renewed, now);
        assert_eq!(decided, Decision::Wait(WAIT));
    }

    /// A node that released a grain refuses placements of that generation or older, under
    /// the same Epoch, and accepts newer ones; a new Epoch lifts the floor.
    #[test]
    fn a_released_grain_refuses_older_placements() {
        let placements = placements(Placement::PreferLocal, None);
        let state = cluster(&[]);
        let accept = |state: &ControlState, generation| {
            placements.accept(&grain(), route(state), generation, 0, state, NodeId(2))
        };
        assert!(accept(&state, 3));

        assert!(placements.release(&grain(), route(&state), 3));
        assert_eq!(
            placements.granted(&grain(), &route(&state), &state, NodeId(2)),
            None
        );
        assert!(!accept(&state, 2), "an older placement");
        assert!(!accept(&state, 3), "the released placement");
        assert!(accept(&state, 4), "a newer placement");
        assert!(
            !placements.release(&grain(), route(&state), 3),
            "a late release of the older placement"
        );
        assert!(
            placements
                .granted(&grain(), &route(&state), &state, NodeId(2))
                .is_some()
        );

        let renewed = cluster(&[Command::Renew {
            node: NodeId(1),
            incarnation: 1,
        }]);
        placements.note(&renewed, NodeId(2), TokioRuntime::new().read());
        assert!(accept(&renewed, 1), "the floor of an old Epoch");
    }

    /// A restarted node refuses granted calls sent from a table older than the one it saw
    /// its renewal in, which may stem from its earlier run.
    #[test]
    fn a_restarted_host_refuses_placements_from_before() {
        let placements = placements(Placement::PreferLocal, Some(7));
        let renewed = cluster(&[Command::Renew {
            node: NodeId(2),
            incarnation: 7,
        }]);
        let at = renewed.last_applied();
        let accept = |table_version| {
            placements.accept(
                &grain(),
                route(&renewed),
                1,
                table_version,
                &renewed,
                NodeId(2),
            )
        };

        assert!(!accept(at.saturating_sub(1)));
        assert!(accept(at));
    }

    /// While the owner moves a grain, calls to it wait, and a second move is refused; once
    /// it ends, the grain runs where it moved, under the new generation.
    #[test]
    fn a_move_holds_calls_until_it_ends() {
        let placements = placements(Placement::PreferLocal, None);
        let state = cluster(&[]);
        let start = TokioRuntime::new().read();
        let later = start.checked_add(WAIT).unwrap();
        placements.note(&state, NodeId(1), start);
        let decide = || placements.decide(&grain(), route(&state), NodeId(2), &state, later);
        assert_eq!(decide(), Decision::There(NodeId(2), 1));

        let moving = placements
            .begin_move(&grain(), route(&state))
            .expect("placed, no move under way");
        assert_eq!(moving.source(), (NodeId(2), 1));
        assert!(
            placements.begin_move(&grain(), route(&state)).is_none(),
            "a second move"
        );
        assert_eq!(decide(), Decision::Wait(MOVE_POLL));
        assert!(!placements.claim(&grain(), route(&state), &state));

        let generation = placements.next_generation();
        moving.finish(NodeId(3), generation);
        assert_eq!(decide(), Decision::There(NodeId(3), generation));

        drop(placements.begin_move(&grain(), route(&state)));
        assert_eq!(
            decide(),
            Decision::There(NodeId(3), generation.saturating_add(1)),
            "a move dropped keeps the grain where it was, under a new generation"
        );

        let mut released = placements.begin_move(&grain(), route(&state)).unwrap();
        released.released(NodeId(1));
        drop(released);
        assert_eq!(
            placements.decide(&grain(), route(&state), NodeId(2), &state, later),
            Decision::Here,
            "a move dropped after the release places the grain on its target"
        );
    }

    /// Grain `key` of type 9.
    fn keyed(key: u64) -> GrainId {
        GrainId::new(GrainTypeId(9), GrainKey::from_u64(key))
    }

    /// Whether node 2 of `placements` accepts a granted request for grain `key` under
    /// `generation` in `state`.
    fn take(placements: &Placements, state: &ControlState, key: u64, generation: u64) -> bool {
        let grain = keyed(key);
        let route = Route::new(state, state.shard_of(&grain).unwrap());
        placements.accept(&grain, route, generation, 0, state, NodeId(2))
    }

    /// Let node 2 of `placements` give up grain `key` under `generation` in `state`, for a
    /// migration.
    fn give_up(placements: &Placements, state: &ControlState, key: u64, generation: u64) {
        let grain = keyed(key);
        let route = Route::new(state, state.shard_of(&grain).unwrap());
        assert!(placements.release(&grain, route, generation), "released");
    }

    /// Past the cap, a host folds its floors into one watermark per assignment Epoch: the
    /// highest generation it gave up.
    #[test]
    fn floors_past_the_cap_fold_into_a_watermark() {
        let placements = placements(Placement::PreferLocal, None).floors(2);
        let state = cluster(&[]);
        let epoch = state.assigned(state.shard_of(&keyed(1)).unwrap());
        for (key, generation) in [(1, 4), (2, 2)] {
            assert!(take(&placements, &state, key, generation));
            give_up(&placements, &state, key, generation);
        }
        assert_eq!(placements.lock().floors.len(), 2, "at the cap");
        assert!(placements.lock().watermarks.is_empty());

        assert!(take(&placements, &state, 3, 3));
        give_up(&placements, &state, 3, 3);
        let book = placements.lock();
        assert!(book.floors.is_empty(), "all folded");
        assert_eq!(book.watermarks, HashMap::from([(epoch, 4)]));
    }

    /// A folded grain's released placement, and older ones, are refused; so is a live
    /// placement the host never took at or below the watermark. A newer one is accepted.
    #[test]
    fn a_folded_floor_refuses_its_stale_generation() {
        let placements = placements(Placement::PreferLocal, None).floors(0);
        let state = cluster(&[]);
        assert!(take(&placements, &state, 1, 3));
        give_up(&placements, &state, 1, 3);
        assert!(placements.lock().floors.is_empty(), "folded at once");

        assert!(!take(&placements, &state, 1, 3), "the released placement");
        assert!(!take(&placements, &state, 1, 2), "an older one");
        assert!(
            !take(&placements, &state, 2, 2),
            "over-refused, never taken"
        );
        assert!(take(&placements, &state, 2, 4), "a newer placement");
    }

    /// A host accepts the grant it holds again, though its generation is at or below the
    /// watermark: it starts no second activation.
    #[test]
    fn a_held_grant_passes_the_watermark() {
        let placements = placements(Placement::PreferLocal, None).floors(0);
        let state = cluster(&[]);
        assert!(take(&placements, &state, 1, 2));
        assert!(take(&placements, &state, 2, 5));
        give_up(&placements, &state, 2, 5);

        assert!(take(&placements, &state, 1, 2), "the held grant");
        assert!(!take(&placements, &state, 1, 3), "another generation");
    }

    /// A forget that finds the grain active again restores its grant, but a watermark that
    /// took its floor in the meantime stays: a stale placement of another grain is still
    /// refused.
    #[test]
    fn undoing_a_forget_never_lowers_a_watermark() {
        let placements = placements(Placement::PreferLocal, None).floors(1);
        let state = cluster(&[]);
        let epoch = state.assigned(state.shard_of(&keyed(1)).unwrap());
        assert!(take(&placements, &state, 1, 6));
        assert!(take(&placements, &state, 2, 2));
        let grain = keyed(1);
        let route = Route::new(&state, state.shard_of(&grain).unwrap());

        let forgot = placements.forget(&grain, route, 6, || {
            // A release of another grain folds the forgotten floor, 6, into the watermark.
            give_up(&placements, &state, 2, 2);
            true
        });
        assert!(!forgot, "the grain runs again");
        assert_eq!(placements.lock().watermarks.get(&epoch), Some(&6));
        assert!(take(&placements, &state, 1, 6), "the restored grant");
        assert!(!take(&placements, &state, 3, 5), "below the watermark");
    }

    /// A new assignment Epoch drops the watermarks of the old one, as it drops floors.
    #[test]
    fn a_new_epoch_drops_the_watermark() {
        let placements = placements(Placement::PreferLocal, None).floors(0);
        let state = cluster(&[]);
        assert!(take(&placements, &state, 1, 3));
        give_up(&placements, &state, 1, 3);
        placements.note(&state, NodeId(2), TokioRuntime::new().read());
        assert_eq!(placements.lock().watermarks.len(), 1, "same Epoch, kept");

        let renewed = cluster(&[Command::Renew {
            node: NodeId(1),
            incarnation: 1,
        }]);
        placements.note(&renewed, NodeId(2), TokioRuntime::new().read());
        assert!(placements.lock().watermarks.is_empty());
        assert!(
            take(&placements, &renewed, 1, 1),
            "the old Epoch's watermark"
        );
    }

    /// The owner places a refused grain anew only on a host that may host it as for a new
    /// placement: active and at least as new as the owner (issue #123). Otherwise the call
    /// gets the directory's entry as it is.
    #[test]
    fn a_refused_grain_is_placed_anew_only_on_a_fit_host() {
        let serve = |node, min| Command::Serve {
            node: NodeId(node),
            interface: raftor_domain::InterfaceId(1),
            versions: raftor_domain::control::Versions { min, max: 3 },
        };
        let fit = cluster(&[serve(1, 2), serve(2, 2)]);
        let older = cluster(&[serve(1, 2), serve(2, 3)]);
        let leaving = cluster(&[Command::Drain { node: NodeId(2) }]);
        let replace = |state: &ControlState| {
            let placements = placements(Placement::PreferLocal, None);
            let assigned = route(state).assigned;
            placements
                .lock()
                .directory
                .insert(grain(), (NodeId(2), assigned, 1));
            placements.replace(&grain(), route(state), 1, state)
        };

        assert_eq!(replace(&fit), Some((NodeId(2), 1)), "placed anew");
        assert_eq!(replace(&older), None, "an older host");
        assert_eq!(replace(&leaving), None, "a host that leaves");

        let renewed = cluster(&[
            serve(1, 2),
            serve(2, 2),
            Command::Renew {
                node: NodeId(1),
                incarnation: 1,
            },
        ]);
        let placements = placements(Placement::PreferLocal, None);
        let stale = route(&fit);
        placements
            .lock()
            .directory
            .insert(grain(), (NodeId(2), stale.assigned, 1));
        assert_eq!(
            placements.replace(&grain(), stale, 1, &renewed),
            None,
            "a route of an Epoch the shard left"
        );
    }

    /// A release that read its route before a table change dropped the Epoch sets no
    /// floor, so a fold carries no watermark of that Epoch, which nothing would prune.
    #[test]
    fn a_dropped_epoch_gets_no_floor_and_no_watermark() {
        let placements = placements(Placement::PreferLocal, None).floors(0);
        let state = cluster(&[]);
        let renewed = cluster(&[Command::Renew {
            node: NodeId(1),
            incarnation: 1,
        }]);
        let now = TokioRuntime::new().read();
        placements.note(&state, NodeId(2), now);
        let read_before = route(&state);
        placements.note(&renewed, NodeId(2), now);

        assert!(placements.release(&grain(), read_before, 3));
        assert!(placements.lock().floors.is_empty());
        assert!(
            placements.lock().watermarks.is_empty(),
            "no stale watermark"
        );

        assert!(placements.release(&grain(), route(&renewed), 3));
        let epoch = route(&renewed).assigned;
        assert_eq!(placements.lock().watermarks, HashMap::from([(epoch, 3)]));
    }
}
