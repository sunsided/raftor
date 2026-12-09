//! The crash path on the leader: shards of dead nodes go to live ones with a new Epoch.

use std::collections::BTreeMap;

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::NodeId;
use raftor_domain::control::Shard;
use raftor_domain::control::Status;
use tracing::Instrument as _;

/// The shards of `state` that need a new owner, each with the node to give it to:
///
/// - a shard whose owner is dead goes to its Handoff's target if that one is active, else
///   to the active node owning the fewest shards ([`least_loaded_from`]), and a replicated
///   shard only to a live replica, or nowhere while none is; a leaving target takes no
///   shard (`Assign` refuses it);
/// - a shard moving to a dead target goes back to its owner, ending the Handoff, or, if the
///   owner is leaving, to the active node owning the fewest shards.
///
/// A leaving node is alive: its shards stay until its own Handoffs move them.
///
/// Empty when no node is active.
pub(crate) fn reassignments(state: &ControlState) -> Vec<(u64, NodeId)> {
    let mut load = active_load(state);
    if load.is_empty() {
        return Vec::new();
    }

    let mut plan = Vec::new();
    let alive = |node: NodeId| state.status(node).is_some_and(Status::is_alive);
    for shard in state.shards() {
        let owner_alive = alive(shard.owner);
        let target = shard.moving_to;
        let target_alive = target.is_some_and(alive);
        let new_owner = match (owner_alive, target) {
            (true, Some(_)) if !target_alive => Some(shard.owner)
                .filter(|owner| load.contains_key(owner))
                .or_else(|| least_loaded_from(state, &load, shard)),
            // A replicated shard's target is a replica (ControlState::begin_handoff), and
            // `load` holds only the nodes that may receive a shard: the checks keep the crash
            // path from ever proposing an assignment that is refused, as to a leaving target.
            (false, Some(to)) if target_alive => Some(to)
                .filter(|to| load.contains_key(to) && state.may_own(shard.first, *to))
                .or_else(|| least_loaded_from(state, &load, shard)),
            (false, _) => least_loaded_from(state, &load, shard),
            (true, _) => None,
        };

        if let Some(owner) = new_owner {
            if owner != shard.owner
                && let Some(count) = load.get_mut(&owner)
            {
                *count = count.saturating_add(1);
            }
            plan.push((shard.first, owner));
        }
    }

    plan
}

/// How many shards each active node owns; the nodes that may receive a shard, so not the
/// ephemeral ones ([`ControlState::takes_shards`]).
pub(crate) fn active_load(state: &ControlState) -> BTreeMap<NodeId, usize> {
    let mut load: BTreeMap<NodeId, usize> = state
        .members()
        .filter(|&(node, _)| state.takes_shards(node))
        .map(|(node, _)| (node, 0))
        .collect();
    for shard in state.shards() {
        if let Some(count) = load.get_mut(&shard.owner) {
            *count = count.saturating_add(1);
        }
    }

    load
}

/// The active node owning the fewest shards, among those that may hold `shard`, to give it
/// to: those at least as new as its owner ([`ControlState::at_least_as_new`], issue #123),
/// else all, since the shard must go somewhere; the lowest id on a tie. A replicated shard
/// goes only to one of its replicas (ADR 0015), which hold its records; `None` when none
/// is active.
pub(crate) fn least_loaded_from(
    state: &ControlState,
    load: &BTreeMap<NodeId, usize>,
    shard: &Shard,
) -> Option<NodeId> {
    let fewest = |newer: bool| {
        load.iter()
            .filter(|&(&node, _)| state.may_own(shard.first, node))
            .filter(|&(&node, _)| !newer || state.at_least_as_new(node, shard.owner))
            .min_by_key(|&(node, count)| (*count, *node))
            .map(|(node, _)| *node)
    };

    fewest(true).or_else(|| fewest(false))
}

/// Commit that `shard` belongs to `owner` under a new Epoch, in a span naming both.
pub(crate) async fn reassign(local: &dyn ControlNode, shard: u64, owner: NodeId) {
    let span = tracing::info_span!(
        "reassign",
        shard = format_args!("{shard:#018x}"),
        to = owner.0,
    );

    async {
        match local.assign(shard, owner).await {
            Ok(()) => tracing::info!("shard reassigned"),
            Err(error) => tracing::warn!(%error, "reassigning the shard failed"),
        }
    }
    .instrument(span)
    .await;
}

#[cfg(test)]
mod tests {
    //! Which shards go where after a node died.

    use raftor_domain::InterfaceId;
    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::Settings;
    use raftor_domain::control::Versions;

    use super::*;

    /// Node 1 founded a cluster at index 1, nodes 2 and 3 joined at indexes 2 and 3.
    fn three() -> ControlState {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        state.apply(3, Command::Join { node: NodeId(3) }).unwrap();
        state
    }

    /// The first shards of `state`.
    fn firsts(state: &ControlState) -> Vec<u64> {
        state.shards().map(|shard| shard.first).collect()
    }

    /// A dead owner's shards never go to an ephemeral member (issue #169).
    #[test]
    fn an_ephemeral_member_gets_no_shard() {
        let mut state = three();
        state
            .apply(4, Command::JoinEphemeral { node: NodeId(4) })
            .unwrap();
        state.apply(5, Command::Dead { node: NodeId(1) }).unwrap();

        let plan = reassignments(&state);
        assert_eq!(plan.len(), firsts(&state).len());
        assert!(plan.iter().all(|(_, owner)| [2, 3].contains(&owner.0)));
    }

    /// Nothing moves while every owner lives.
    #[test]
    fn nothing_moves_while_owners_live() {
        assert_eq!(reassignments(&three()), []);
    }

    /// A dead owner's replicated shard goes to a live replica, never to another node, and
    /// waits while no replica lives (ADR 0015).
    #[test]
    fn a_replicated_shard_goes_only_to_a_replica() {
        let mut state = three();
        state.apply(4, Command::Join { node: NodeId(4) }).unwrap();
        let shard = firsts(&state)[0];
        let replicate = Command::Replicate {
            shard,
            replicas: [1, 3, 4].map(NodeId).into(),
        };
        state.apply(5, replicate).unwrap();
        state.apply(6, Command::Dead { node: NodeId(1) }).unwrap();

        let to = |state: &ControlState| {
            reassignments(state)
                .into_iter()
                .find(|(first, _)| *first == shard)
                .map(|(_, owner)| owner)
        };
        assert_eq!(to(&state), Some(NodeId(3)));

        state.apply(7, Command::Dead { node: NodeId(3) }).unwrap();
        assert_eq!(to(&state), Some(NodeId(4)));
        state.apply(8, Command::Dead { node: NodeId(4) }).unwrap();
        assert_eq!(to(&state), None, "no replica lives");
    }

    /// A dead node's shards are spread over the live nodes, evenly.
    #[test]
    fn dead_owners_shards_are_spread_evenly() {
        let mut state = three();
        state.apply(4, Command::Dead { node: NodeId(1) }).unwrap();

        let plan = reassignments(&state);
        assert_eq!(plan.len(), firsts(&state).len());
        let to = |node| {
            plan.iter()
                .filter(|(_, owner)| *owner == NodeId(node))
                .count()
        };
        let (two, three) = (to(2), to(3));
        assert_eq!(to(1), 0);
        assert_eq!(two + three, firsts(&state).len());
        assert!(two > 0 && three > 0, "{two} and {three}");
        assert!(two.abs_diff(three) <= 1, "{two} and {three}");
    }

    /// A dead node's shards go to the live nodes at least as new as it, while any is
    /// (issue #123); with only older nodes left they still go somewhere.
    #[test]
    fn dead_owners_shards_prefer_newer_builds() {
        let mut state = three();
        for (index, (node, max)) in (4..).zip([(1, 2), (2, 1), (3, 2)]) {
            let serve = Command::Serve {
                node: NodeId(node),
                interface: InterfaceId(7),
                versions: Versions { min: 1, max },
            };
            state.apply(index, serve).unwrap();
        }
        let mut both_newer_dead = state.clone();
        state.apply(7, Command::Dead { node: NodeId(1) }).unwrap();

        let plan = reassignments(&state);
        assert_eq!(plan.len(), firsts(&state).len());
        assert!(
            plan.iter().all(|(_, owner)| *owner == NodeId(3)),
            "{plan:?}"
        );

        both_newer_dead
            .apply(7, Command::Dead { node: NodeId(3) })
            .unwrap();
        both_newer_dead
            .apply(8, Command::Dead { node: NodeId(1) })
            .unwrap();
        let plan = reassignments(&both_newer_dead);
        assert!(
            plan.iter().all(|(_, owner)| *owner == NodeId(2)),
            "{plan:?}"
        );
    }

    /// A dead owner's moving shard goes to its target; a shard moving to a dead target goes
    /// back to its owner.
    #[test]
    fn handoffs_resolve_towards_the_live_node() {
        let mut state = three();
        let (first, second) = (firsts(&state)[0], firsts(&state)[1]);
        // Both move to node 3, though node 2 would be the least-loaded choice for the
        // first: only the Handoff sends it to node 3.
        for (index, shard) in (4..).zip([first, second]) {
            let command = Command::BeginHandoff {
                shard,
                to: NodeId(3),
            };
            state.apply(index, command).unwrap();
        }
        let mut owner_dead = state.clone();
        owner_dead
            .apply(6, Command::Dead { node: NodeId(1) })
            .unwrap();
        state.apply(6, Command::Dead { node: NodeId(3) }).unwrap();

        let plan = reassignments(&owner_dead);
        assert!(plan.contains(&(first, NodeId(3))), "{plan:?}");
        assert!(plan.contains(&(second, NodeId(3))), "{plan:?}");
        assert_eq!(
            reassignments(&state),
            [(first, NodeId(1)), (second, NodeId(1))]
        );
    }

    /// A leaving owner keeps its shards; a shard it hands to a target that dies goes to an
    /// active node instead, since a leaving node takes nothing back.
    #[test]
    fn leaving_owners_are_alive() {
        let mut state = three();
        let first = firsts(&state)[0];
        state.apply(4, Command::Drain { node: NodeId(1) }).unwrap();
        assert_eq!(reassignments(&state), []);

        let handoff = Command::BeginHandoff {
            shard: first,
            to: NodeId(3),
        };
        state.apply(5, handoff).unwrap();
        state.apply(6, Command::Dead { node: NodeId(3) }).unwrap();
        assert_eq!(reassignments(&state), [(first, NodeId(2))]);
    }

    /// A dead owner's shard moving to a leaving target goes to an active node, since
    /// `Assign` refuses a leaving one.
    #[test]
    fn a_leaving_target_takes_no_shard() {
        let mut state = three();
        let first = firsts(&state)[0];
        let handoff = Command::BeginHandoff {
            shard: first,
            to: NodeId(3),
        };
        state.apply(4, handoff).unwrap();
        state.apply(5, Command::Drain { node: NodeId(3) }).unwrap();
        state.apply(6, Command::Dead { node: NodeId(1) }).unwrap();
        assert_eq!(state.shard(first).unwrap().moving_to, Some(NodeId(3)));
        assert_eq!(state.status(NodeId(3)), Some(Status::Leaving));

        let plan = reassignments(&state);
        assert!(plan.contains(&(first, NodeId(2))), "{plan:?}");
        for (index, (shard, owner)) in (7..).zip(plan) {
            state
                .apply(index, Command::Assign { shard, owner })
                .unwrap();
        }
    }

    /// With no active node left, nothing can be planned.
    #[test]
    fn no_plan_without_live_nodes() {
        let mut state = three();
        for (index, node) in (4..).zip([2, 3, 1]) {
            let dead = Command::Dead { node: NodeId(node) };
            state.apply(index, dead).unwrap();
        }

        assert_eq!(reassignments(&state), []);
    }
}
