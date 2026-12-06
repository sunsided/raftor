//! Model check of Handoff fencing (E5.7, ADRs 0003 and 0004) with stateright.
//!
//! One grain, a counter, on two nodes. The control plane may move the grain's shard back
//! and forth under a new Epoch each time. A node learns of a move only when it chooses to
//! (a partition can keep it stale forever), and acts on what it knows:
//!
//! - it loads the state, stages an increment, and writes it through [`check_write`], the
//!   rule every storage provider shares, under the Epoch it learned;
//! - a refused write poisons the activation, which drops what it loaded and staged;
//! - the output gate releases a reply only once its write was accepted.
//!
//! The checker explores every interleaving and checks two properties:
//!
//! - **AC-9:** storage never accepts a write under an Epoch older than one it already
//!   accepted, so a stale owner never overwrites a newer owner's state;
//! - **AC-10:** every released reply survives: no two replies report the same count, and
//!   none reports more than storage holds, so a stale owner never acknowledges a write
//!   that is lost.
//!
//! Each property is also checked against a broken variant: without the Epoch fence, and
//! without the output gate, the checker must find a counterexample.

use raftor_domain::Epoch;
use raftor_domain::Etag;
use raftor_domain::storage::check_write;
use stateright::Checker as _;
use stateright::Model;
use stateright::Property;

/// The two nodes.
const NODES: usize = 2;

/// How many times the shard may move; bounds the Epochs.
const MOVES: u64 = 2;

/// The highest count a turn may stage; bounds the turns.
const TURNS: u64 = 3;

/// The most replies a run may release.
const MAX_REPLIES: usize = 5;

/// What the model may break, to show that its properties depend on each rule.
#[derive(Clone, Debug)]
struct Fencing {
    /// Whether writes are refused when storage holds a newer Epoch.
    epoch_fence: bool,
    /// Whether a reply waits for its write to be accepted.
    output_gate: bool,
}

/// One node's view and activation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Node {
    /// The Epoch under which this node last learned it owns the shard; `None` before it
    /// learned so. Never cleared: a partitioned node keeps acting on it.
    owns: Option<u64>,
    /// The loaded state and its version; `None` while not active.
    loaded: Option<(Option<Etag>, u64)>,
    /// The staged count of a turn; `None` between turns.
    staged: Option<u64>,
    /// A reply the output gate holds, with the count it reports.
    reply: Option<u64>,
}

/// The whole system.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct State {
    /// The shard's owner and Epoch in the committed control state.
    owner: usize,
    /// The shard's current Epoch.
    epoch: u64,
    /// The grain's record.
    storage: Storage,
    /// The counts reported by released replies, in release order.
    acked: Vec<u64>,
    /// The nodes.
    nodes: [Node; NODES],
}

/// The grain's record in storage, and what the model tracks about its writes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Storage {
    /// The stored version and count; `None` before the first write.
    stored: Option<(Etag, u64)>,
    /// The newest Epoch a write was accepted under.
    newest_write: u64,
    /// Whether a write was ever accepted under an Epoch older than `newest_write`.
    stale_write: bool,
}

impl Storage {
    /// The stored count, zero before the first write.
    fn count(&self) -> u64 {
        self.stored.map_or(0, |(_, count)| count)
    }
}

/// A step one part of the system takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Action {
    /// The control plane moves the shard to the other node under a new Epoch.
    Move,
    /// The node reads the committed control state.
    Learn(usize),
    /// The node activates the grain: it reads storage.
    Load(usize),
    /// The node runs a turn: it stages an increment.
    Stage(usize),
    /// The node writes the staged count.
    Commit(usize),
    /// The output gate releases the node's reply.
    Release(usize),
}

impl Model for Fencing {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let first = Node {
            owns: Some(0),
            ..Node::default()
        };
        vec![State {
            nodes: [first, Node::default()],
            ..State::default()
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.epoch < MOVES {
            actions.push(Action::Move);
        }

        for (index, node) in state.nodes.iter().enumerate() {
            if state.owner == index && node.owns != Some(state.epoch) {
                actions.push(Action::Learn(index));
            }
            if node.owns.is_some() && node.loaded.is_none() {
                actions.push(Action::Load(index));
            }
            if node.staged.is_none()
                && node.reply.is_none()
                && node.loaded.is_some_and(|(_, count)| count < TURNS)
            {
                actions.push(Action::Stage(index));
            }
            if node.staged.is_some() {
                actions.push(Action::Commit(index));
            }
            if node.reply.is_some() {
                actions.push(Action::Release(index));
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        let epoch = state.epoch;
        match action {
            Action::Move => {
                state.owner = usize::from(state.owner == 0);
                state.epoch = epoch.saturating_add(1);
            }
            Action::Learn(index) => state.nodes.get_mut(index)?.owns = Some(epoch),
            Action::Load(index) => {
                let stored = state
                    .storage
                    .stored
                    .map(|(etag, count)| (Some(etag), count));
                state.nodes.get_mut(index)?.loaded = Some(stored.unwrap_or((None, 0)));
            }
            Action::Stage(index) => self.stage(state.nodes.get_mut(index)?),
            Action::Commit(index) => {
                self.commit(&mut state.storage, state.nodes.get_mut(index)?);
            }
            Action::Release(index) => {
                let count = state.nodes.get_mut(index)?.reply.take()?;
                state.acked.push(count);
            }
        }

        Some(state)
    }

    // Without the output gate, a node can release a reply, fail its write, reload and
    // release again forever; a few more replies than turns show the failure already.
    fn within_boundary(&self, state: &State) -> bool {
        state.acked.len() <= MAX_REPLIES
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(NO_STALE_WRITE, no_stale_write),
            Property::always(REPLIES_SURVIVE, replies_survive),
        ]
    }
}

/// AC-9, by name.
const NO_STALE_WRITE: &str = "no stale owner overwrites a newer one (AC-9)";

/// AC-10, by name.
const REPLIES_SURVIVE: &str = "every released reply survives (AC-10)";

/// Whether storage never accepted a write under an Epoch older than one it accepted before.
fn no_stale_write(_: &Fencing, state: &State) -> bool {
    !state.storage.stale_write
}

/// Whether no two released replies report the same count and none reports more than
/// storage holds.
fn replies_survive(_: &Fencing, state: &State) -> bool {
    let stored = state.storage.count();
    let mut acked = state.acked.clone();
    acked.sort_unstable();
    acked.dedup();
    acked.len() == state.acked.len() && acked.iter().all(|count| *count <= stored)
}

impl Fencing {
    /// Stage an increment of `node`'s loaded count; without the output gate, its reply is
    /// ready at once.
    fn stage(&self, node: &mut Node) {
        let Some((_, count)) = node.loaded else {
            return;
        };

        let next = count.saturating_add(1);
        node.staged = Some(next);
        if !self.output_gate {
            node.reply = Some(next);
        }
    }

    /// Write `node`'s staged count to `storage` under the Epoch the node owns by. Accepted,
    /// it becomes the loaded state and, with the output gate, its reply is ready. Refused,
    /// the activation is poisoned: it drops what it loaded and staged.
    fn commit(&self, storage: &mut Storage, node: &mut Node) {
        let (Some(count), Some((expected, _)), Some(owns)) = (node.staged, node.loaded, node.owns)
        else {
            return;
        };

        let stored = storage.stored.map(|(etag, _)| etag);
        let fence = if self.epoch_fence { owns } else { u64::MAX };
        let Ok(etag) = check_write(stored, expected, Epoch(fence)) else {
            node.loaded = None;
            node.staged = None;
            return;
        };

        let etag = Etag {
            epoch: Epoch(owns),
            ..etag
        };
        storage.stale_write |= owns < storage.newest_write;
        storage.newest_write = storage.newest_write.max(owns);
        storage.stored = Some((etag, count));
        node.loaded = Some((Some(etag), count));
        node.staged = None;
        if self.output_gate {
            node.reply = Some(count);
        }
    }
}

/// Explore every interleaving of `model`.
fn check(model: Fencing) -> impl stateright::Checker<Fencing> {
    model.checker().spawn_bfs().join()
}

/// With the Epoch fence and the output gate, no interleaving breaks either property.
#[test]
fn fencing_holds() {
    let checker = check(Fencing {
        epoch_fence: true,
        output_gate: true,
    });
    checker.assert_properties();
    assert!(
        checker.unique_state_count() > 100,
        "the model explored too little"
    );
}

/// Without the Epoch fence, a stale owner that loads again writes over the newer owner's
/// state.
#[test]
fn without_the_fence_a_stale_owner_overwrites() {
    let checker = check(Fencing {
        epoch_fence: false,
        output_gate: true,
    });
    checker.assert_any_discovery(NO_STALE_WRITE);
}

/// Without the output gate, a reply reports a write that storage then refuses.
#[test]
fn without_the_gate_a_lost_write_is_acknowledged() {
    let checker = check(Fencing {
        epoch_fence: true,
        output_gate: false,
    });
    checker.assert_any_discovery(REPLIES_SURVIVE);
}
