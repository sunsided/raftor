//! Leaving nodes on the leader: every shard of a node that is leaving is handed off.

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use tracing::Instrument as _;

use crate::crash::active_load;
use crate::crash::least_loaded_from;

/// The Handoffs to begin for the shards of leaving nodes that are not moving yet: each goes
/// to the active node owning the fewest shards, counting the moves planned before it, and
/// preferring nodes at least as new as the leaving one.
/// Empty when no node is active.
pub(crate) fn moves(state: &ControlState) -> Vec<(u64, NodeId)> {
    let mut load = active_load(state);
    let leaving = |node: NodeId| state.status(node) == Some(Status::Leaving);

    let mut plan = Vec::new();
    for shard in state.shards() {
        if !leaving(shard.owner) || shard.moving_to.is_some() {
            continue;
        }

        // None for a replicated shard none of whose other replicas is active: it waits.
        let Some(to) = least_loaded_from(state, &load, shard) else {
            continue;
        };
        if let Some(count) = load.get_mut(&to) {
            *count = count.saturating_add(1);
        }
        plan.push((shard.first, to));
    }

    plan
}

/// Commit the start of the Handoff of `shard` to `to`, in a span naming both.
pub(crate) async fn hand_off(local: &dyn ControlNode, shard: u64, to: NodeId) {
    let span = tracing::info_span!("drain", shard = format_args!("{shard:#018x}"), to = to.0);

    async {
        if let Err(error) = local.begin_handoff(shard, to).await {
            tracing::warn!(%error, "handing off a leaving node's shard failed");
        }
    }
    .instrument(span)
    .await;
}

#[cfg(test)]
mod tests {
    //! Where a leaving node's shards go.

    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::Settings;

    use super::*;

    /// Node 1 founded a cluster, owning every shard; nodes 2 and 3 joined; node 1 leaves.
    fn leaving_founder() -> ControlState {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        state.apply(3, Command::Join { node: NodeId(3) }).unwrap();
        state.apply(4, Command::Drain { node: NodeId(1) }).unwrap();
        state
    }

    /// A leaving owner hands its replicated shard to a replica only (ADR 0015).
    #[test]
    fn a_replicated_shard_leaves_to_a_replica() {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        };
        state.apply(1, bootstrap).unwrap();
        for (index, node) in (2..).zip(2..=4) {
            state
                .apply(index, Command::Join { node: NodeId(node) })
                .unwrap();
        }
        let shard = state.shards().next().unwrap().first;
        let replicate = Command::Replicate {
            shard,
            replicas: [1, 3, 4].map(NodeId).into(),
        };
        state.apply(5, replicate).unwrap();
        state.apply(6, Command::Drain { node: NodeId(1) }).unwrap();

        let plan = moves(&state);
        let to = plan
            .iter()
            .find(|(first, _)| *first == shard)
            .map(|(_, to)| *to);
        assert!(matches!(to, Some(NodeId(3 | 4))), "{to:?}");
        assert_eq!(
            plan.len(),
            state.shards().count(),
            "every shard still moves"
        );
    }

    /// Nothing moves while no node is leaving.
    #[test]
    fn nothing_moves_without_a_leaving_node() {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        assert_eq!(moves(&state), []);
    }

    /// Every shard of the leaving node moves, spread evenly over the active nodes; a shard
    /// already moving is left to its Handoff.
    #[test]
    fn leaving_shards_spread_evenly() {
        let mut state = leaving_founder();
        let first = state.shards().next().unwrap().first;
        let handoff = Command::BeginHandoff {
            shard: first,
            to: NodeId(3),
        };
        state.apply(5, handoff).unwrap();

        let plan = moves(&state);
        assert_eq!(plan.len(), state.shards().count() - 1);
        assert!(plan.iter().all(|(shard, _)| *shard != first));
        let to = |node| plan.iter().filter(|(_, to)| *to == NodeId(node)).count();
        assert_eq!(to(1), 0);
        assert!(to(2).abs_diff(to(3)) <= 1, "{} and {}", to(2), to(3));
    }
}
