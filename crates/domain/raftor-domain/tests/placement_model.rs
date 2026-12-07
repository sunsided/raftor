//! Model check of grain placement (issue #163, ADR 0003 amendments of 2026-12-07) with
//! stateright.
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
