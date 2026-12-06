//! Graceful Handoff (ADR 0010, ROADMAP step 5).
//!
//! A Handoff of a shard from node A to node B has two phases:
//!
//! ```mermaid
//! sequenceDiagram
//!     participant L as Leader
//!     participant A as Owner A
//!     participant B as Target B
//!     L->>L: commit BeginHandoff(S, B)
//!     Note over A: refuses new calls to S ("moving"),<br/>runs what is queued, deactivates
//!     L->>L: drain period passes
//!     L->>L: commit CompleteHandoff(S), new Epoch
//!     Note over B: activates S's grains lazily from storage
//! ```
//!
//! The owner's side lives in routing and activation: a moving shard's calls are answered
//! "moving", and its activations drain and go. This crate is the leader's side,
//! [`complete_handoffs`]: it commits the end of each Handoff once the shard has been moving
//! for the drain period. The leader learns nothing from the owner; a turn still running on A
//! after the drain period is fenced by Epoch, since B writes under the new one.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_rt::Runtime;
use tracing::Instrument as _;

/// How often the leader checks for Handoffs due to complete.
pub const TICK: Duration = Duration::from_millis(250);

/// Complete every Handoff that has been running for `drain`, forever, while this node leads.
///
/// `drain` should cover the owner's cancellation grace period, so its running turns commit
/// before the target takes over. A node that becomes leader counts from when it first sees
/// the Handoff. Errors of one tick are logged and the next tick tries again.
pub async fn complete_handoffs(local: &dyn ControlNode, runtime: &dyn Runtime, drain: Duration) {
    let mut moving = BTreeMap::new();
    loop {
        runtime.sleep(TICK).await;
        if local.leader_view().is_none() {
            moving.clear();
            continue;
        }

        for shard in due(&local.current(), &mut moving, TICK, drain) {
            complete(local, &local.current(), shard).await;
        }
    }
}

/// The shards of `state` that have been moving for at least `drain`, after counting
/// `elapsed` more for each moving shard in `moving`, which forgets shards no longer moving.
fn due(
    state: &ControlState,
    moving: &mut BTreeMap<u64, Duration>,
    elapsed: Duration,
    drain: Duration,
) -> Vec<u64> {
    let now_moving: BTreeSet<u64> = state
        .shards()
        .filter(|shard| shard.moving_to.is_some())
        .map(|shard| shard.first)
        .collect();
    moving.retain(|shard, _| now_moving.contains(shard));

    now_moving
        .into_iter()
        .filter(|&shard| {
            let waited = moving.entry(shard).or_default();
            *waited = waited.saturating_add(elapsed);
            *waited >= drain
        })
        .collect()
}

/// Commit the end of the Handoff of `shard`, in a span naming its owner and target.
async fn complete(local: &dyn ControlNode, state: &ControlState, shard: u64) {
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
}
