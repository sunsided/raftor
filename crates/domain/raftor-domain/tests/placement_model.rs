//! Model check of grain placement (issue #163, ADR 0003 amendments of 2026-12-07 and
//! 2026-12-08) with stateright.
//!
//! One volatile grain of a non-owner placement, an owner and two hosts, and an abstract
//! clock in ticks. The owner places the grain on a host by sending it a grant, which the
//! host may receive late, more than once, or never. The control plane may declare a host
//! dead, and the owner may restart, after which it renews its shards under a new Epoch.
//!
//! - **Leases:** a host is in contact with the leader until it is declared dead; each
//!   contact also brings it the current Epoch (its Lease is tied to the log, issue #158).
//!   It serves while less than `L + D` has passed since its last contact: `D` is the most
//!   its clock may lag.
//! - **Grants:** a host runs the grain under a grant it accepted while it holds its Lease,
//!   knows the grant's Epoch and is above its release floor. A contact under a newer Epoch
//!   voids the grant.
//! - **Owner:** it places only once renewed after a restart, only after the wait since it
//!   began owning under its Epoch, and only on a host it has not seen gone. It places a
//!   grain whose host it saw gone only after the wait since then. When the grain goes
//!   idle, its host releases it, raising its floor, and the owner forgets the placement.
//!
//! The property: at no time do two hosts run the grain. Each safeguard has a broken
//! variant that the checker must reject: no wait, a wait shorter than `L + D`, no renewal
//! after a restart, no release floor, and no Epoch check on grants. A grant keeps the Epoch
//! it was sent under and stays deliverable, as a late or repeated message would; the
//! placement bound keeps the pool small. Migration is left out; it moves the grain under
//! a new generation and the same floor as a release does.
//!
//! The [`floors`] module checks bounded release floors and re-placement after a refusal
//! (issue #141) with two grains and no clock.

use stateright::Checker as _;
use stateright::Model;
use stateright::Property;

/// The Lease period `L`, in ticks.
const LEASE: u8 = 3;

/// The drift bound `D`, in ticks.
const DRIFT: u8 = 2;

/// The last tick explored.
const END: u8 = 8;

/// The most placements explored.
const PLACEMENTS: u8 = 2;

/// The hosts.
const HOSTS: usize = 2;

/// The protocol, with switches for its safeguards.
#[derive(Clone, Debug)]
struct Placement {
    /// How long the owner waits, in ticks; `L + D` is correct.
    wait: u8,
    /// Whether a restarted owner renews under a new Epoch and waits before placing.
    renew: bool,
    /// Whether a released host refuses grants at or below its floor.
    floor: bool,
    /// Whether a host refuses grants under another Epoch than the one it knows.
    epoch_check: bool,
}

/// A grant on its way to a host: generation, Epoch and host.
type Grant = (u8, u8, usize);

/// What one host knows and runs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Host {
    /// Whether the control plane declared it dead; it hears from no one then.
    dead: bool,
    /// The tick of its last contact.
    contact: u8,
    /// The Epoch it learned at that contact.
    epoch: u8,
    /// The generation it runs the grain under, and that grant's Epoch.
    running: Option<(u8, u8)>,
    /// The highest generation it released.
    floor: u8,
}

/// What the owner knows.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Owner {
    /// Whether it may place: it renewed since its last restart.
    renewed: bool,
    /// The tick it began owning under the current Epoch; it places only after the wait.
    since: Option<u8>,
    /// Where it placed the grain: host and generation.
    placed: Option<(usize, u8)>,
    /// When it first saw each host gone.
    gone: [Option<u8>; HOSTS],
    /// The last generation it handed out.
    generation: u8,
    /// Whether it restarted already; one restart is explored.
    restarted: bool,
}

/// The whole system.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct State {
    /// The current tick.
    now: u8,
    /// The shard's Epoch.
    epoch: u8,
    /// Placements made so far.
    placements: u8,
    /// The owner.
    owner: Owner,
    /// The hosts.
    hosts: [Host; HOSTS],
    /// Grants sent, which may arrive at any time, more than once.
    grants: Vec<Grant>,
}

/// One step.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Action {
    /// The clock advances one tick.
    Tick,
    /// A host hears from the leader and learns the Epoch.
    Contact(usize),
    /// The control plane declares a host dead.
    Kill(usize),
    /// The owner sees that a host is gone.
    See(usize),
    /// The owner places the grain on a host.
    Place(usize),
    /// A grant arrives at its host.
    Deliver(usize),
    /// The grain goes idle on its host, which releases it; the owner forgets it.
    Release,
    /// The owner restarts and forgets everything.
    Restart,
    /// The restarted owner renews its shards under a new Epoch.
    Renew,
}

impl Placement {
    /// Whether `host` holds its Lease at `now`: less than `L + D` since its last contact.
    fn leased(host: &Host, now: u8) -> bool {
        now < host.contact.saturating_add(LEASE).saturating_add(DRIFT)
    }

    /// Whether `host` runs the grain at `now`.
    fn runs(host: &Host, now: u8) -> bool {
        host.running.is_some() && Self::leased(host, now)
    }

    /// Whether the owner may place the grain on `host` in `state`.
    fn may_place(&self, state: &State, host: usize) -> bool {
        let owner = &state.owner;
        let waited =
            |since: Option<u8>| since.is_none_or(|t| state.now >= t.saturating_add(self.wait));
        let free = match owner.placed {
            None => true,
            Some((on, _)) => owner
                .gone
                .get(on)
                .copied()
                .flatten()
                .is_some_and(|t| waited(Some(t))),
        };

        state.placements < PLACEMENTS
            && owner.renewed
            && waited(owner.since)
            && owner.gone.get(host).copied().flatten().is_none()
            && owner.placed.is_none_or(|(on, _)| on != host)
            && free
    }
}

impl Model for Placement {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            owner: Owner {
                renewed: true,
                ..Owner::default()
            },
            ..State::default()
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.now < END {
            actions.push(Action::Tick);
        }
        for (index, host) in state.hosts.iter().enumerate() {
            if !host.dead && (host.contact != state.now || host.epoch != state.epoch) {
                actions.push(Action::Contact(index));
            }
            if !host.dead {
                actions.push(Action::Kill(index));
            }
            if host.dead && state.owner.gone.get(index).copied().flatten().is_none() {
                actions.push(Action::See(index));
            }
            if self.may_place(state, index) {
                actions.push(Action::Place(index));
            }
        }
        actions.extend((0..state.grants.len()).map(Action::Deliver));
        if state.owner.placed.is_some() {
            actions.push(Action::Release);
        }
        if !state.owner.restarted {
            actions.push(Action::Restart);
        }
        if !state.owner.renewed {
            actions.push(Action::Renew);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        let now = state.now;
        match action {
            Action::Tick => state.now = now.saturating_add(1),
            Action::Contact(index) => {
                let epoch = state.epoch;
                let host = state.hosts.get_mut(index)?;
                host.contact = now;
                host.epoch = epoch;
                if host.running.is_some_and(|(_, granted)| granted != epoch) {
                    host.running = None;
                }
            }
            Action::Kill(index) => state.hosts.get_mut(index)?.dead = true,
            Action::See(index) => *state.owner.gone.get_mut(index)? = Some(now),
            Action::Place(index) => {
                let generation = state.owner.generation.saturating_add(1);
                state.owner.generation = generation;
                state.owner.placed = Some((index, generation));
                state.placements = state.placements.saturating_add(1);
                state.grants.push((generation, state.epoch, index));
            }
            Action::Deliver(grant) => {
                let (generation, epoch, index) = *state.grants.get(grant)?;
                let (floor, epoch_check) = (self.floor, self.epoch_check);
                let host = state.hosts.get_mut(index)?;
                let fresh = !floor || generation > host.floor;
                let current = !epoch_check || host.epoch == epoch;
                if fresh && current && Self::leased(host, now) {
                    host.running = Some((generation, epoch));
                }
            }
            Action::Release => {
                let (index, generation) = state.owner.placed.take()?;
                let host = state.hosts.get_mut(index)?;
                if host
                    .running
                    .is_some_and(|(running, _)| running == generation)
                {
                    host.running = None;
                }
                host.floor = host.floor.max(generation);
            }
            Action::Restart => {
                state.owner = Owner {
                    renewed: !self.renew,
                    restarted: true,
                    ..Owner::default()
                };
            }
            Action::Renew => {
                state.epoch = state.epoch.saturating_add(1);
                state.owner.renewed = true;
                state.owner.since = Some(now);
            }
        }

        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![Property::always(SINGLE, single_activation)]
    }
}

/// The property's name.
const SINGLE: &str = "at most one host runs the grain";

/// Whether at most one host runs the grain in `state`.
fn single_activation(_: &Placement, state: &State) -> bool {
    let running = state
        .hosts
        .iter()
        .filter(|host| Placement::runs(host, state.now))
        .count();

    running <= 1
}

/// Explore every interleaving of `model`, on two threads.
fn check(model: Placement) -> impl stateright::Checker<Placement> {
    model.checker().threads(2).spawn_bfs().join()
}

/// The correct protocol.
fn correct() -> Placement {
    Placement {
        wait: LEASE.saturating_add(DRIFT),
        renew: true,
        floor: true,
        epoch_check: true,
    }
}

/// With every safeguard, no interleaving runs the grain twice.
#[test]
fn placement_holds() {
    let checker = check(correct());
    checker.assert_properties();
    assert!(
        checker.unique_state_count() > 1_000,
        "the model explored too little"
    );
}

/// Without the wait, the owner places the grain anew while a host it saw gone still runs it.
#[test]
fn without_the_wait_a_gone_host_still_runs() {
    let checker = check(Placement {
        wait: 0,
        ..correct()
    });
    checker.assert_any_discovery(SINGLE);
}

/// A wait one tick shorter than `L + D` is not enough: the gone host's clock may lag by `D`.
#[test]
fn a_shorter_wait_is_not_enough() {
    let checker = check(Placement {
        wait: LEASE.saturating_add(DRIFT).saturating_sub(1),
        ..correct()
    });
    checker.assert_any_discovery(SINGLE);
}

/// Without renewing, a restarted owner places the grain while its earlier placement runs.
#[test]
fn without_renewal_a_restarted_owner_places_twice() {
    let checker = check(Placement {
        renew: false,
        ..correct()
    });
    checker.assert_any_discovery(SINGLE);
}

/// Without the floor, a late grant brings a released grain back while it runs elsewhere.
#[test]
fn without_the_floor_a_late_grant_runs_twice() {
    let checker = check(Placement {
        floor: false,
        ..correct()
    });
    checker.assert_any_discovery(SINGLE);
}

/// Without the Epoch check, a grant from before the owner's restart starts the grain on a
/// host while the renewed owner's placement runs elsewhere.
#[test]
fn without_the_epoch_check_an_old_grant_runs_twice() {
    let checker = check(Placement {
        epoch_check: false,
        ..correct()
    });
    checker.assert_any_discovery(SINGLE);
}

/// Model check of bounded release floors and re-placement (issue #141, ADR 0003 amendment
/// of 2026-12-08).
///
/// Two grains, an owner and two hosts, without a clock: the model above checks leases and
/// the wait, so here a renewal reaches every host at once, as the wait makes sure. A host
/// keeps an exact floor per grain it gave up, up to a cap, and folds them all into one
/// watermark per Epoch past it. It accepts a grant it holds already, or one above the
/// grain's floor and the Epoch's watermark. A forget runs in two steps, so that a release
/// of the other grain can land in between; its undo restores the grant. The owner may
/// place a grain anew on its host without telling the host, as a dropped move or a move to
/// its own source does. A caller whose call is refused reports the refused generation to
/// the owner, which places the grain anew on the same host.
mod floors {
    use stateright::Checker as _;
    use stateright::Model;
    use stateright::Property;

    /// The most generations the owner draws: placements and placements anew.
    const DRAWS: u8 = 4;

    /// The hosts.
    const HOSTS: usize = 2;

    /// The grains.
    const GRAINS: usize = 2;

    /// The Epochs: the first, and the one after the owner's renewal.
    const EPOCHS: usize = 2;

    /// The protocol, with at most one safeguard broken.
    #[derive(Clone, Debug)]
    struct Floors {
        /// The most exact floors a host keeps.
        cap: usize,
        /// The broken safeguard; `None` for the correct protocol.
        fault: Option<Fault>,
    }

    /// A broken safeguard.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Fault {
        /// A host keeps its exact floors past the cap.
        NoFold,
        /// The undo of a forget restores the watermarks from before it.
        LowerOnUndo,
        /// The owner places a refused grain on the other host.
        Elsewhere,
        /// The owner answers a refusal with the same generation.
        SameGeneration,
        /// A watermark holds for every Epoch, and outlives its own.
        EpochBlind,
    }

    /// A grant on its way to a host: grain, generation, Epoch and host.
    type Grant = (usize, u8, u8, usize);

    /// A forget under way on a host.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    struct Undo {
        /// The grant given up: generation and Epoch.
        held: (u8, u8),
        /// The floor the forget set, unless a fold took it.
        floor: Option<(u8, u8)>,
        /// The grain's floor before.
        prior: Option<(u8, u8)>,
        /// The watermarks before.
        watermarks: [u8; EPOCHS],
    }

    /// What one host holds.
    #[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
    struct Host {
        /// For each grain, the generation and Epoch of the grant it holds.
        held: [Option<(u8, u8)>; GRAINS],
        /// For each grain, the Epoch and generation of its exact floor.
        floors: [Option<(u8, u8)>; GRAINS],
        /// For each Epoch, its watermark; 0 for none, as generations start at 1.
        watermarks: [u8; EPOCHS],
        /// For each grain, the forget under way.
        forgetting: [Option<Undo>; GRAINS],
    }

    /// What a grain's caller last did.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
    enum Caller {
        /// It sent nothing yet, or the owner placed the grain nowhere.
        #[default]
        Idle,
        /// It sent a call granted under this generation.
        Sent(u8),
        /// The host refused the call granted under this generation.
        Refused(u8),
        /// The host ran its call.
        Done,
    }

    /// What the owner knows.
    #[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
    struct Owner {
        /// Whether it may place: it renewed since its last restart.
        renewed: bool,
        /// For each grain, the host and generation it placed it under.
        placed: [Option<(usize, u8)>; GRAINS],
        /// For each grain, whether a forget of it is under way; calls wait then.
        moving: [bool; GRAINS],
        /// The last generation it handed out.
        generation: u8,
        /// Whether it restarted already; one restart is explored.
        restarted: bool,
    }

    /// The whole system.
    #[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
    struct State {
        /// The shard's Epoch, which every host knows.
        epoch: u8,
        /// Generations drawn so far.
        draws: u8,
        /// The owner.
        owner: Owner,
        /// The hosts.
        hosts: [Host; HOSTS],
        /// Grants sent, which may arrive at any time, more than once.
        grants: Vec<Grant>,
        /// The callers, one per grain.
        callers: [Caller; GRAINS],
        /// The owner's answer to a refusal of its current placement in the last step:
        /// grain, host and generation.
        answer: Option<(usize, usize, u8)>,
    }

    /// One step.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    enum Action {
        /// The owner places a grain on a host, for its caller.
        Place(usize, usize),
        /// A grant arrives at its host.
        Deliver(usize),
        /// A grain's caller calls it again where the owner placed it.
        Call(usize),
        /// A grain's caller reports a refusal to the owner.
        Report(usize),
        /// The owner places a grain anew on its host without telling the host.
        Bump(usize),
        /// A grain's host releases it, and the owner forgets it.
        Release(usize),
        /// A grain's host starts to give it up, as the owner asks after an idle report.
        ForgetBegin(usize),
        /// The forget ends: given up, or undone (`true`) as the grain runs again.
        ForgetEnd(usize, bool),
        /// The owner restarts and forgets everything.
        Restart,
        /// The restarted owner renews its shards under a new Epoch; every host learns it.
        Renew,
    }

    impl Floors {
        /// Whether `safeguard` works.
        fn has(&self, safeguard: Fault) -> bool {
            self.fault != Some(safeguard)
        }

        /// The watermark of `host` that holds for `epoch`.
        fn watermark(&self, host: &Host, epoch: u8) -> u8 {
            if self.has(Fault::EpochBlind) {
                host.watermarks
                    .get(usize::from(epoch))
                    .copied()
                    .unwrap_or(0)
            } else {
                host.watermarks.iter().copied().max().unwrap_or(0)
            }
        }

        /// Whether `host` takes `grain` under `generation` and `epoch`: it holds that
        /// grant, or the generation passes the floors ([`Floors::passes`]).
        fn admits(&self, host: &Host, grain: usize, generation: u8, epoch: u8) -> bool {
            let held = host.held.get(grain).copied().flatten() == Some((generation, epoch));
            held || self.passes(host, grain, generation, epoch)
        }

        /// Whether `generation` of `grain` under `epoch` is above the grain's floor on
        /// `host` and the watermark that holds for `epoch` there.
        fn passes(&self, host: &Host, grain: usize, generation: u8, epoch: u8) -> bool {
            let floored = host
                .floors
                .get(grain)
                .copied()
                .flatten()
                .is_some_and(|(floor_epoch, floor)| floor_epoch == epoch && generation <= floor);
            let marked = generation <= self.watermark(host, epoch);

            !(floored || marked)
        }

        /// Raise the floor of `grain` on `host` to `generation` under `epoch`, and fold
        /// the floors past the cap. Returns the floor set, unless a fold took it.
        fn raise(
            &self,
            host: &mut Host,
            grain: usize,
            generation: u8,
            epoch: u8,
        ) -> Option<(u8, u8)> {
            let slot = host.floors.get_mut(grain)?;
            let floor = match *slot {
                Some((floor_epoch, floor)) if floor_epoch == epoch => floor.max(generation),
                _ => generation,
            };
            *slot = Some((epoch, floor));
            if !self.has(Fault::NoFold) || host.floors.iter().flatten().count() <= self.cap {
                return Some((epoch, floor));
            }

            for (floor_epoch, floor) in host.floors.iter_mut().filter_map(Option::take) {
                if let Some(watermark) = host.watermarks.get_mut(usize::from(floor_epoch)) {
                    *watermark = (*watermark).max(floor);
                }
            }
            None
        }

        /// The owner draws the next generation in `state`, places `grain` on `host` under
        /// it and sends the grant.
        fn draw(state: &mut State, grain: usize, host: usize) -> Option<u8> {
            let generation = state.owner.generation.saturating_add(1);
            state.owner.generation = generation;
            state.draws = state.draws.saturating_add(1);
            *state.owner.placed.get_mut(grain)? = Some((host, generation));
            state.grants.push((grain, generation, state.epoch, host));
            Some(generation)
        }

        /// The actions on `grain` in `state`.
        fn of_grain(state: &State, grain: usize, actions: &mut Vec<Action>) {
            let owner = &state.owner;
            let placed = owner.placed.get(grain).copied().flatten();
            let caller = state.callers.get(grain).copied().unwrap_or_default();
            let draw = owner.renewed && state.draws < DRAWS;
            if placed.is_some() && matches!(caller, Caller::Idle | Caller::Done) {
                actions.push(Action::Call(grain));
            }
            if matches!(caller, Caller::Refused(_)) {
                actions.push(Action::Report(grain));
            }
            if owner.moving.get(grain).copied().unwrap_or(false) {
                actions.extend([false, true].map(|undo| Action::ForgetEnd(grain, undo)));
                return;
            }
            let Some((host, generation)) = placed else {
                if draw {
                    actions.extend((0..HOSTS).map(|host| Action::Place(grain, host)));
                }
                return;
            };
            if draw {
                actions.push(Action::Bump(grain));
            }
            actions.push(Action::Release(grain));
            let held = state
                .hosts
                .get(host)
                .and_then(|host| host.held.get(grain).copied().flatten());
            if held.is_some_and(|(held, _)| held == generation) {
                actions.push(Action::ForgetBegin(grain));
            }
        }

        /// Deliver grant `index` in `state` at its host.
        fn deliver(&self, state: &mut State, index: usize) -> Option<()> {
            let (grain, generation, epoch, at) = *state.grants.get(index)?;
            let current = state.epoch == epoch;
            let host = state.hosts.get_mut(at)?;
            let accepted = current && self.admits(host, grain, generation, epoch);
            let held = host.held.get_mut(grain)?;
            let newer =
                held.is_some_and(|(held, held_epoch)| held_epoch == epoch && held > generation);
            if accepted && !newer {
                *held = Some((generation, epoch));
            }
            let caller = state.callers.get_mut(grain)?;
            if *caller == Caller::Sent(generation) {
                *caller = if accepted {
                    Caller::Done
                } else {
                    Caller::Refused(generation)
                };
            }
            Some(())
        }

        /// The owner's answer in `state` to the refusal of `grain` its caller reports.
        fn report(&self, state: &mut State, grain: usize) -> Option<()> {
            let Caller::Refused(refused) = *state.callers.get(grain)? else {
                return None;
            };
            let owner = &state.owner;
            let placed = *owner.placed.get(grain)?;
            let redraw = owner.renewed
                && state.draws < DRAWS
                && !owner.moving.get(grain).copied().unwrap_or(true)
                && placed.is_some_and(|(_, generation)| generation == refused);
            let caller = match placed {
                Some((host, _)) if redraw && self.has(Fault::SameGeneration) => {
                    let target = if self.has(Fault::Elsewhere) {
                        host
                    } else {
                        usize::from(host == 0)
                    };
                    let generation = Self::draw(state, grain, target)?;
                    state.answer = Some((grain, target, generation));
                    Caller::Sent(generation)
                }
                Some((host, _)) if redraw => {
                    // The fault: the refused generation again, instead of a new one.
                    state.answer = Some((grain, host, refused));
                    Caller::Sent(refused)
                }
                Some((_, generation)) => Caller::Sent(generation),
                None => Caller::Idle,
            };
            *state.callers.get_mut(grain)? = caller;
            Some(())
        }

        /// The host of `grain` in `state` releases it, and the owner forgets it.
        fn release(&self, state: &mut State, grain: usize) -> Option<()> {
            let (at, generation) = state.owner.placed.get_mut(grain)?.take()?;
            let epoch = state.epoch;
            let host = state.hosts.get_mut(at)?;
            let held = host.held.get_mut(grain)?;
            if held.is_some_and(|(held, _)| held <= generation) {
                *held = None;
            }
            self.raise(host, grain, generation, epoch);
            Some(())
        }

        /// The host of `grain` in `state` starts to give it up.
        fn forget_begin(&self, state: &mut State, grain: usize) -> Option<()> {
            let (at, generation) = state.owner.placed.get(grain).copied().flatten()?;
            *state.owner.moving.get_mut(grain)? = true;
            let epoch = state.epoch;
            let host = state.hosts.get_mut(at)?;
            let held = host.held.get_mut(grain)?.take()?;
            let prior = host.floors.get(grain).copied().flatten();
            let watermarks = host.watermarks;
            let floor = self.raise(host, grain, generation, epoch);
            *host.forgetting.get_mut(grain)? = Some(Undo {
                held,
                floor,
                prior,
                watermarks,
            });
            Some(())
        }

        /// The forget of `grain` in `state` ends, undone if `undo`.
        fn forget_end(&self, state: &mut State, grain: usize, undo: bool) -> Option<()> {
            let (at, _) = state.owner.placed.get(grain).copied().flatten()?;
            *state.owner.moving.get_mut(grain)? = false;
            let host = state.hosts.get_mut(at)?;
            let forgot = host.forgetting.get_mut(grain)?.take()?;
            if !undo {
                *state.owner.placed.get_mut(grain)? = None;
                return Some(());
            }

            host.held.get_mut(grain)?.get_or_insert(forgot.held);
            let floor = host.floors.get_mut(grain)?;
            if forgot.floor.is_some() && *floor == forgot.floor {
                *floor = forgot.prior;
            }
            if !self.has(Fault::LowerOnUndo) {
                host.watermarks = forgot.watermarks;
            }
            Some(())
        }

        /// The owner renews under a new Epoch in `state`, and every host learns it: it
        /// drops the grants and floors of the old Epoch, and its watermark if keyed.
        fn renew(&self, state: &mut State) {
            state.epoch = state.epoch.saturating_add(1);
            state.owner.renewed = true;
            let epoch = state.epoch;
            for host in &mut state.hosts {
                for held in &mut host.held {
                    if held.is_some_and(|(_, granted)| granted != epoch) {
                        *held = None;
                    }
                }
                for floor in &mut host.floors {
                    if floor.is_some_and(|(floor_epoch, _)| floor_epoch != epoch) {
                        *floor = None;
                    }
                }
                if self.has(Fault::EpochBlind) {
                    for (other, watermark) in host.watermarks.iter_mut().enumerate() {
                        if other != usize::from(epoch) {
                            *watermark = 0;
                        }
                    }
                }
            }
        }

        /// The caller of `grain` in `state` calls it where the owner placed it, or for the
        /// first time under the placement `fresh` the owner made for it.
        fn send(state: &mut State, grain: usize, fresh: Option<usize>) -> Option<()> {
            let generation = match fresh {
                Some(host) => Self::draw(state, grain, host)?,
                None => state.owner.placed.get(grain).copied().flatten()?.1,
            };
            *state.callers.get_mut(grain)? = Caller::Sent(generation);
            Some(())
        }

        /// The owner places `grain` anew on its host in `state`, without telling the host.
        fn bump(state: &mut State, grain: usize) -> Option<()> {
            let (host, _) = state.owner.placed.get(grain).copied().flatten()?;
            Self::draw(state, grain, host)?;
            Some(())
        }
    }

    impl Model for Floors {
        type State = State;
        type Action = Action;

        fn init_states(&self) -> Vec<State> {
            vec![State {
                owner: Owner {
                    renewed: true,
                    ..Owner::default()
                },
                ..State::default()
            }]
        }

        fn actions(&self, state: &State, actions: &mut Vec<Action>) {
            for grain in 0..GRAINS {
                Self::of_grain(state, grain, actions);
            }
            actions.extend((0..state.grants.len()).map(Action::Deliver));
            let forgetting = state.owner.moving.iter().any(|moving| *moving);
            if !state.owner.restarted && !forgetting {
                actions.push(Action::Restart);
            }
            if !state.owner.renewed {
                actions.push(Action::Renew);
            }
        }

        fn next_state(&self, last: &State, action: Action) -> Option<State> {
            let mut state = last.clone();
            state.answer = None;
            match action {
                Action::Place(grain, host) => Self::send(&mut state, grain, Some(host))?,
                Action::Deliver(index) => self.deliver(&mut state, index)?,
                Action::Call(grain) => Self::send(&mut state, grain, None)?,
                Action::Report(grain) => self.report(&mut state, grain)?,
                Action::Bump(grain) => Self::bump(&mut state, grain)?,
                Action::Release(grain) => self.release(&mut state, grain)?,
                Action::ForgetBegin(grain) => self.forget_begin(&mut state, grain)?,
                Action::ForgetEnd(grain, undo) => self.forget_end(&mut state, grain, undo)?,
                Action::Restart => {
                    state.owner = Owner {
                        restarted: true,
                        ..Owner::default()
                    };
                }
                Action::Renew => self.renew(&mut state),
            }

            Some(state)
        }

        fn properties(&self) -> Vec<Property<Self>> {
            vec![
                Property::always(SINGLE, single_activation),
                Property::always(ABOVE, counter_above_floors),
                Property::always(ACCEPTED, answer_accepted),
                Property::always(BOUNDED, floors_bounded),
                Property::sometimes(REPLACED, |_, state: &State| state.answer.is_some()),
            ]
        }
    }

    /// At most one host runs each grain.
    const SINGLE: &str = "at most one host runs each grain";

    /// The owner's counter is at least every floor and watermark of its Epoch.
    const ABOVE: &str = "the owner's last generation is at least every floor of its Epoch";

    /// A refused caller gets back a generation its host accepts.
    const ACCEPTED: &str = "a refused caller gets an accepted generation";

    /// A host keeps at most the cap of exact floors.
    const BOUNDED: &str = "a host keeps at most the cap of floors";

    /// The owner answers a refusal of its current placement.
    const REPLACED: &str = "the owner answers a refusal of its current placement";

    /// Whether at most one host runs each grain in `state`: holds its grant, or is
    /// giving it up.
    fn single_activation(_: &Floors, state: &State) -> bool {
        (0..GRAINS).all(|grain| {
            let runs = |host: &&Host| {
                let held = host.held.get(grain).copied().flatten().is_some();
                held || host.forgetting.get(grain).copied().flatten().is_some()
            };
            state.hosts.iter().filter(runs).count() <= 1
        })
    }

    /// Whether, while the owner is renewed, its last generation is at least every floor
    /// and every watermark a host keeps, of any Epoch, in `state`, so that a fresh draw
    /// passes them. A host must have dropped those of earlier Epochs, whose counter ran
    /// higher.
    fn counter_above_floors(_: &Floors, state: &State) -> bool {
        let generation = state.owner.generation;
        !state.owner.renewed
            || state.hosts.iter().all(|host| {
                let floors = host.floors.iter().flatten().map(|(_, floor)| floor);
                floors
                    .chain(&host.watermarks)
                    .all(|floor| *floor <= generation)
            })
    }

    /// Whether the generation the owner answered a refusal with in the last step, if
    /// any, is above the grain's floor and the Epoch's watermark on the answered host, as
    /// they stand right after the answer. A held grant does not count: the refused
    /// placement is one the host does not hold.
    fn answer_accepted(model: &Floors, state: &State) -> bool {
        state.answer.is_none_or(|(grain, host, generation)| {
            state
                .hosts
                .get(host)
                .is_some_and(|host| model.passes(host, grain, generation, state.epoch))
        })
    }

    /// Whether each host in `state` keeps at most the cap of exact floors. By its shape,
    /// a host keeps at most one watermark per Epoch.
    fn floors_bounded(model: &Floors, state: &State) -> bool {
        state
            .hosts
            .iter()
            .all(|host| host.floors.iter().flatten().count() <= model.cap)
    }

    /// Explore every interleaving of `model`, on two threads.
    fn check(model: Floors) -> impl stateright::Checker<Floors> {
        model.checker().threads(2).spawn_bfs().join()
    }

    /// The correct protocol, keeping no exact floors: every floor is a watermark at once.
    fn correct() -> Floors {
        Floors {
            cap: 0,
            fault: None,
        }
    }

    /// With every safeguard, every property holds, and a refusal of a live placement is
    /// reached and answered.
    #[test]
    fn floors_hold() {
        let checker = check(correct());
        checker.assert_properties();
        assert!(
            checker.unique_state_count() > 1_000,
            "the model explored too little"
        );
    }

    /// With one exact floor per host, a second floor folds both into the watermark; every
    /// property holds too.
    #[test]
    fn floors_hold_with_one_exact_floor() {
        let checker = check(Floors {
            cap: 1,
            ..correct()
        });
        checker.assert_properties();
    }

    /// An undo that restores the watermarks from before the forget drops the release of
    /// the other grain in between: its late grant runs it a second time.
    #[test]
    fn an_undo_that_lowers_the_watermark_runs_twice() {
        let checker = check(Floors {
            fault: Some(Fault::LowerOnUndo),
            ..correct()
        });
        checker.assert_any_discovery(SINGLE);
    }

    /// An owner that answers a refusal by placing the grain on the other host starts a
    /// second activation, as the first host may still run it.
    #[test]
    fn placing_a_refused_grain_elsewhere_runs_twice() {
        let checker = check(Floors {
            fault: Some(Fault::Elsewhere),
            ..correct()
        });
        checker.assert_any_discovery(SINGLE);
    }

    /// An owner that answers a refusal with the same generation leaves its caller refused.
    #[test]
    fn the_same_generation_is_refused_again() {
        let checker = check(Floors {
            fault: Some(Fault::SameGeneration),
            ..correct()
        });
        checker.assert_any_discovery(ACCEPTED);
    }

    /// A watermark that outlives its Epoch is above the counter of the restarted owner, so
    /// a fresh placement is refused.
    #[test]
    fn a_watermark_of_an_old_epoch_refuses_fresh_placements() {
        let checker = check(Floors {
            fault: Some(Fault::EpochBlind),
            ..correct()
        });
        checker.assert_any_discovery(ABOVE);
    }

    /// Without the fold, exact floors pile up past the cap.
    #[test]
    fn without_the_fold_floors_pile_up() {
        let checker = check(Floors {
            fault: Some(Fault::NoFold),
            ..correct()
        });
        checker.assert_any_discovery(BOUNDED);
    }
}
