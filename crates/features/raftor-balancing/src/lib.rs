//! Count-based shard balancing (ADR 0010, ROADMAP step 5).
//!
//! While its node leads, [`run`] evens out how many shards each active node owns: it moves
//! one shard at a time from the node owning the most to the node owning the fewest, through
//! a graceful Handoff (`raftor-handoff` completes it). It starts no Handoff while another is
//! in flight, waits `pace` between checks, and stops once the counts differ by at most one.
//! Shards of a dead node are the crash path's: until they are reassigned, nothing moves.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::time::Duration;

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_rt::Runtime;

/// Balance shard counts, forever, while this node leads: every `pace`, begin at most one
/// Handoff ([`next_move`]). Errors are logged and the next check tries again.
pub async fn run(local: &dyn ControlNode, runtime: &dyn Runtime, pace: Duration) {
    loop {
        runtime.sleep(pace).await;
        if local.leader_view().is_none() {
            continue;
        }

        let Some((shard, to)) = next_move(&local.current()) else {
            continue;
        };
        let span = tracing::info_span!("balance", shard = format_args!("{shard:#018x}"), to = to.0);
        let _entered = span.enter();
        if let Err(error) = local.begin_handoff(shard, to).await {
            tracing::warn!(%error, "beginning a balancing handoff failed");
        }
    }
}

/// The next balancing move in `state`: a shard of the active node owning the most shards,
/// and the active node owning the fewest to move it to. `None` while a Handoff is in
/// flight, while a dead node still owns shards, or once the counts differ by at most one.
/// Ties go to the lower node id; the shard moved is its owner's last.
#[must_use]
pub fn next_move(state: &ControlState) -> Option<(u64, NodeId)> {
    if state.shards().any(|shard| shard.moving_to.is_some()) {
        return None;
    }

    let mut owned: BTreeMap<NodeId, Vec<u64>> = state
        .members()
        .filter(|(_, status)| *status == Status::Active)
        .map(|(node, _)| (node, Vec::new()))
        .collect();
    // A shard whose owner is not active belongs to the crash path: no move until it is
    // reassigned, so the `?` ends the check on purpose.
    for shard in state.shards() {
        owned.get_mut(&shard.owner)?.push(shard.first);
    }

    let (_, most) = owned
        .iter()
        .max_by_key(|&(node, shards)| (shards.len(), std::cmp::Reverse(*node)))?;
    let (&emptiest, fewest) = owned
        .iter()
        .min_by_key(|&(node, shards)| (shards.len(), *node))?;
    if most.len() <= fewest.len().saturating_add(1) {
        return None;
    }

    // The fullest owns at least two more than the emptiest, so they differ.
    Some((*most.last()?, emptiest))
}

#[cfg(test)]
mod tests {
    //! Which shard moves where.

    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::Settings;

    use super::*;

    /// Log indexes for commands, counting up from the one after the last used.
    struct Log {
        /// The state the commands apply to.
        state: ControlState,
        /// The index of the next command.
        next: u64,
    }

    impl Log {
        /// Apply `command` at the next index.
        fn apply(&mut self, command: Command) {
            self.state.apply(self.next, command).unwrap();
            self.next = self.next.wrapping_add(1);
        }

        /// Apply every balancing move until none is left, completing each Handoff at once
        /// and checking that no second move is offered while one is in flight.
        fn settle(&mut self) {
            while let Some((shard, to)) = next_move(&self.state) {
                self.apply(Command::BeginHandoff { shard, to });
                assert_eq!(next_move(&self.state), None, "a second move in flight");
                self.apply(Command::CompleteHandoff { shard });
            }
        }

        /// How many shards each node owns.
        fn counts(&self) -> BTreeMap<NodeId, usize> {
            let mut counts = BTreeMap::<NodeId, usize>::new();
            for shard in self.state.shards() {
                let count = counts.entry(shard.owner).or_default();
                *count = count.wrapping_add(1);
            }
            counts
        }
    }

    /// A cluster that node 1 founded, owning every shard, joined by `others`.
    fn founded(others: &[u64]) -> Log {
        let mut log = Log {
            state: ControlState::default(),
            next: 1,
        };
        log.apply(Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        });
        for &node in others {
            log.apply(Command::Join { node: NodeId(node) });
        }
        log
    }

    /// A single node has nothing to balance.
    #[test]
    fn single_node_stays() {
        assert_eq!(next_move(&founded(&[]).state), None);
    }

    /// The founder's shards spread evenly over three nodes, one Handoff at a time.
    #[test]
    fn shards_spread_evenly() {
        let mut log = founded(&[2, 3]);
        let first = next_move(&log.state).unwrap();
        assert_eq!(first.1, NodeId(2), "the emptiest node, lowest id first");

        log.settle();
        let counts = log.counts();
        let (min, max) = (
            counts.values().min().unwrap(),
            counts.values().max().unwrap(),
        );
        assert_eq!(counts.len(), 3);
        assert!(max.abs_diff(*min) <= 1, "{counts:?}");
    }

    /// A node that joins a balanced cluster receives its share.
    #[test]
    fn a_new_node_gets_its_share() {
        let mut log = founded(&[2, 3]);
        log.settle();
        log.apply(Command::Join { node: NodeId(4) });

        log.settle();
        let counts = log.counts();
        assert_eq!(counts.get(&NodeId(4)), Some(&64), "{counts:?}");
    }

    /// Nothing moves while a dead node still owns shards; the crash path goes first.
    #[test]
    fn waits_for_the_crash_path() {
        let mut log = founded(&[2, 3]);
        log.apply(Command::Dead { node: NodeId(1) });
        assert_eq!(next_move(&log.state), None);
    }
}
