//! Graceful Handoff on the leader: complete each one once its drain period has passed.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use raftor_domain::Epoch;
use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use tracing::Instrument as _;

/// The shards of `state` that have been moving for at least `drain`, after counting
/// `elapsed` more for each moving shard in `moving`, which forgets shards no longer moving.
///
/// `moving` keys each shard by its first hash and Epoch. A completed Handoff, and an
/// `Assign` (which cancels a Handoff), gives the shard a new Epoch, so a Handoff begun right after it, before this runs again, counts
/// from zero instead of inheriting the old count.
pub(crate) fn due(
    state: &ControlState,
    moving: &mut BTreeMap<(u64, Epoch), Duration>,
    elapsed: Duration,
    drain: Duration,
) -> Vec<u64> {
    let now_moving: BTreeSet<(u64, Epoch)> = state
        .shards()
        .filter(|shard| shard.moving_to.is_some())
        .map(|shard| (shard.first, shard.epoch))
        .collect();
    moving.retain(|key, _| now_moving.contains(key));

    now_moving
        .into_iter()
        .filter(|&key| {
            let waited = moving.entry(key).or_default();
            *waited = waited.saturating_add(elapsed);
            *waited >= drain
        })
        .map(|(shard, _)| shard)
        .collect()
}

/// Commit the end of the Handoff of `shard`, in a span naming its owner and target.
pub(crate) async fn complete(local: &dyn ControlNode, state: &ControlState, shard: u64) {
    let Some(info) = state.shard(shard) else {
        return;
    };
    let span = tracing::info_span!(
        "handoff",
        shard = format_args!("{shard:#018x}"),
        from = info.owner.0,
        to = info.moving_to.map(|node| node.0),
    );

    async {
        match local.complete_handoff(shard).await {
            Ok(()) => tracing::info!("handoff completed"),
            Err(error) => tracing::warn!(%error, "completing the handoff failed"),
        }
    }
    .instrument(span)
    .await;
}

#[cfg(test)]
mod tests {
    //! When a Handoff is due.

    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Settings;

    use super::*;

    /// A cluster of nodes 1 and 2, with the first shard moving from 1 to 2.
    fn moving() -> (ControlState, u64) {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 1 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        let shard = state.shards().next().unwrap().first;
        let begin = Command::BeginHandoff {
            shard,
            to: NodeId(2),
        };
        state.apply(3, begin).unwrap();
        (state, shard)
    }

    /// A Handoff is due once it has been moving for the drain period, not before.
    #[test]
    fn due_after_the_drain_period() {
        let (state, shard) = moving();
        let (tick, drain) = (Duration::from_secs(1), Duration::from_secs(3));
        let mut counted = BTreeMap::new();

        assert_eq!(due(&state, &mut counted, tick, drain), Vec::<u64>::new());
        assert_eq!(due(&state, &mut counted, tick, drain), Vec::<u64>::new());
        assert_eq!(due(&state, &mut counted, tick, drain), [shard]);
    }

    /// A shard that stopped moving is forgotten, so a later Handoff of it waits in full.
    #[test]
    fn finished_handoffs_are_forgotten() {
        let (state, shard) = moving();
        let (tick, drain) = (Duration::from_secs(1), Duration::from_secs(2));
        let mut counted = BTreeMap::new();
        due(&state, &mut counted, tick, drain);

        let mut done = state.clone();
        done.apply(4, Command::CompleteHandoff { shard }).unwrap();
        assert_eq!(due(&done, &mut counted, tick, drain), Vec::<u64>::new());
        assert_eq!(counted, BTreeMap::new());

        assert_eq!(due(&state, &mut counted, tick, drain), Vec::<u64>::new());
    }

    /// A shard handed on right after its Handoff completed, before the next check, waits
    /// the full drain period again.
    #[test]
    fn a_shard_handed_on_at_once_waits_in_full() {
        let (mut state, shard) = moving();
        state.apply(4, Command::Join { node: NodeId(3) }).unwrap();
        let (tick, drain) = (Duration::from_secs(1), Duration::from_secs(2));
        let mut counted = BTreeMap::new();
        due(&state, &mut counted, tick, drain);
        assert_eq!(due(&state, &mut counted, tick, drain), [shard]);

        state.apply(5, Command::CompleteHandoff { shard }).unwrap();
        let on = Command::BeginHandoff {
            shard,
            to: NodeId(3),
        };
        state.apply(6, on).unwrap();
        assert_eq!(due(&state, &mut counted, tick, drain), Vec::<u64>::new());
        assert_eq!(due(&state, &mut counted, tick, drain), [shard]);
    }
}
