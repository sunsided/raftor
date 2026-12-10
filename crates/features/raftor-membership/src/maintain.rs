//! Voter maintenance and dead-node detection on the leader (ADR 0010).
//!
//! Every node runs [`maintain()`] once it is a member; it acts only while its node leads.
//! Each tick:
//!
//! ```mermaid
//! flowchart LR
//!     tick([tick]) --> leads{leads?}
//!     leads -- no --> forget[forget silences] --> tick
//!     leads -- yes --> silence[track how long each node is silent]
//!     silence --> plan[plan]
//!     plan --> dead[declare silent members dead]
//!     dead --> voters[set the voter set]
//!     voters --> tick
//! ```
//!
//! A member silent for [`DEAD_AFTER`] is declared dead and loses its vote; so is a member
//! that is no Raft voter or learner for as long, whose learner was never added. A leaving
//! member loses its vote at once, and is removed once it holds no shard; so is a dead
//! member, and a learner the control state no longer lists. The voters are
//! the leader, then the other responsive voters, then responsive learners by id, up to the
//! configured count and always odd.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::LeaderView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_rt::Runtime;

/// How often the leader checks the group.
pub const TICK: Duration = Duration::from_millis(500);

/// How long a node may go without acknowledging the leader before it is declared dead.
pub const DEAD_AFTER: Duration = Duration::from_secs(5);

/// What the leader changes in one tick.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// Active members to declare dead, by id.
    pub dead: Vec<NodeId>,
    /// The new voter set; `None` when the current one stays.
    pub voters: Option<BTreeSet<NodeId>>,
    /// Leaving and dead members to remove, by id: they hold no shard and no vote.
    pub removed: Vec<NodeId>,
}

/// Keep the voter count and declare silent nodes dead, forever, while this node leads.
///
/// Errors of one tick are logged and the next tick tries again.
pub async fn maintain(local: &dyn ControlNode, runtime: &dyn Runtime) {
    let mut unacked = BTreeMap::new();
    loop {
        runtime.sleep(TICK).await;
        let Some(view) = local.leader_view() else {
            unacked.clear();
            continue;
        };

        let state = local.current();
        let silence = track_silence(&view, &state, &mut unacked);
        let plan = plan(&view, &state, &silence);
        carry_out(local, plan).await;
    }
}

/// How long each node has been silent: its last acknowledgement's age, or, for a node that
/// has not acknowledged this leader yet, the ticks counted in `unacked` since it was seen.
/// An alive member of `state` that Raft does not replicate to counts as unacknowledged: its
/// `Join` committed, but the leader that admitted it fell before adding its learner, and a
/// joiner that vanished then never asks again. Such a member's count starts over once Raft
/// replicates to it, so a learner added late still gets its time to catch up.
fn track_silence(
    view: &LeaderView,
    state: &ControlState,
    unacked: &mut BTreeMap<NodeId, (bool, Duration)>,
) -> BTreeMap<NodeId, Duration> {
    let replicated = |node: &NodeId| {
        *node == view.leader || view.voters.contains(node) || view.learners.contains(node)
    };
    let unreplicated: Vec<NodeId> = state
        .members()
        .filter(|&(node, status)| status.is_alive() && !replicated(&node))
        .map(|(node, _)| node)
        .collect();
    unacked.retain(|node, _| view.acks.get(node) == Some(&None) || unreplicated.contains(node));

    let acks = view.acks.iter().map(|(&node, &ack)| (node, ack));
    acks.chain(unreplicated.iter().map(|&node| (node, None)))
        .map(|(node, ack)| {
            let silent = ack.unwrap_or_else(|| {
                let target = replicated(&node);
                let (was_target, counted) = unacked.entry(node).or_insert((target, Duration::ZERO));
                if *was_target != target {
                    (*was_target, *counted) = (target, Duration::ZERO);
                }
                *counted = counted.saturating_add(TICK);
                *counted
            });
            (node, silent)
        })
        .collect()
}

/// Declare the planned nodes dead, then change the voters. Each failure is logged and
/// stops nothing else; the next tick tries again.
async fn carry_out(local: &dyn ControlNode, plan: Plan) {
    for node in plan.dead {
        if let Err(error) = local.declare_dead(node).await {
            tracing::debug!(%error, node = node.0, "declaring a node dead failed");
        }
    }

    if let Some(voters) = plan.voters
        && let Err(error) = local.set_voters(voters).await
    {
        tracing::debug!(%error, "changing the voters failed");
    }

    for node in plan.removed {
        match local.remove(node).await {
            Ok(()) => tracing::info!(node = node.0, "node removed"),
            Err(error) => tracing::debug!(%error, node = node.0, "removing a node failed"),
        }
    }
}

/// What the leader of `view` changes, given the committed `state` and how long each other
/// node has been `silent`. Nothing before the cluster is bootstrapped.
#[must_use]
pub fn plan(view: &LeaderView, state: &ControlState, silent: &BTreeMap<NodeId, Duration>) -> Plan {
    let Some(settings) = state.settings() else {
        return Plan::default();
    };

    let responsive = |node: &NodeId| {
        *node == view.leader || silent.get(node).is_some_and(|age| *age < DEAD_AFTER)
    };
    // An ephemeral member never votes (issue #169).
    let active =
        |node: &NodeId| state.status(*node) == Some(Status::Active) && !state.is_ephemeral(*node);
    let alive = |node: &NodeId| state.status(*node).is_some_and(Status::is_alive);
    let dead = silent
        .keys()
        .filter(|node| alive(node) && !responsive(node))
        .copied()
        .collect();

    // Learners must have acknowledged this leader: one that never did may still be catching up.
    let acked = |node: &&NodeId| view.acks.get(*node).is_some_and(Option::is_some);
    let candidates = std::iter::once(view.leader)
        .chain(view.voters.iter().copied().filter(|n| *n != view.leader))
        .chain(view.learners.iter().filter(acked).copied())
        .filter(|node| active(node) && responsive(node));
    let mut chosen: Vec<NodeId> = candidates.collect();
    chosen.truncate(odd_at_most(usize::from(settings.voters).min(chosen.len())));
    let chosen: BTreeSet<NodeId> = chosen.into_iter().collect();

    // A leader the control state does not list as active chooses nobody; never empty the
    // voter set on its word. A leaving leader hands its vote to the others and steps down.
    let leader_leaving = state.status(view.leader) == Some(Status::Leaving);
    let keeps_leader = chosen.contains(&view.leader) || (leader_leaving && !chosen.is_empty());
    Plan {
        dead,
        voters: (keeps_leader && chosen != view.voters).then_some(chosen),
        removed: removable(view, state),
    }
}

/// The members that can go: leaving ones and dead ones that hold no shard and no vote. Dead
/// is final (a node that comes back refuses to start), and a short-lived node gets a new id
/// at most starts (issue #170), so without this each crash would leave a dead member and a
/// learner behind for good, replicated to forever. Also the learners the
/// control state no longer lists, whose removal from Raft failed after their `Leave`
/// committed: a learner is added only after its `Join`, so none of them is still joining.
fn removable(view: &LeaderView, state: &ControlState) -> Vec<NodeId> {
    let members = state.members().filter(|&(node, status)| {
        let goes = status != Status::Active;
        goes && !view.voters.contains(&node) && state.held_by(node).is_none()
    });
    let unlisted = view
        .learners
        .iter()
        .copied()
        .filter(|node| state.status(*node).is_none());

    members.map(|(node, _)| node).chain(unlisted).collect()
}

/// The largest odd number not above `n`, and at least one.
fn odd_at_most(n: usize) -> usize {
    if n.is_multiple_of(2) {
        n.saturating_sub(1).max(1)
    } else {
        n
    }
}

#[cfg(test)]
mod tests {
    //! Silence of members Raft does not replicate to; the plan is tested in `tests/`.

    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::Settings;

    use super::*;

    /// A member whose learner was never added, after its admitting leader fell, is counted
    /// silent tick by tick and declared dead after [`DEAD_AFTER`].
    #[test]
    fn a_member_without_a_learner_is_declared_dead() {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        let view = LeaderView {
            leader: NodeId(1),
            voters: BTreeSet::from([NodeId(1)]),
            learners: BTreeSet::new(),
            acks: BTreeMap::new(),
        };

        let mut unacked = BTreeMap::new();
        let ticks = DEAD_AFTER.as_millis() / TICK.as_millis();
        for _ in 1..ticks {
            let silence = track_silence(&view, &state, &mut unacked);
            assert_eq!(plan(&view, &state, &silence).dead, [], "dead too early");
        }
        let silence = track_silence(&view, &state, &mut unacked);

        assert_eq!(silence.get(&NodeId(2)), Some(&DEAD_AFTER));
        assert_eq!(plan(&view, &state, &silence).dead, [NodeId(2)]);
    }

    /// A member counted silent while Raft did not replicate to it starts over once it is a
    /// learner, so a learner added late gets its full time to catch up.
    #[test]
    fn a_late_learner_starts_its_count_over() {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        let mut view = LeaderView {
            leader: NodeId(1),
            voters: BTreeSet::from([NodeId(1)]),
            learners: BTreeSet::new(),
            acks: BTreeMap::new(),
        };

        let mut unacked = BTreeMap::new();
        let ticks = DEAD_AFTER.as_millis() / TICK.as_millis();
        for _ in 1..ticks {
            track_silence(&view, &state, &mut unacked);
        }
        view.learners.insert(NodeId(2));
        view.acks.insert(NodeId(2), None);
        let silence = track_silence(&view, &state, &mut unacked);

        assert_eq!(silence.get(&NodeId(2)), Some(&TICK));
        assert_eq!(plan(&view, &state, &silence).dead, []);
    }
}
