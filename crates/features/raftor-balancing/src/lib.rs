//! Shard balancing by load (ADR 0010, issue #122).
//!
//! While its node leads, [`run`] asks for the load on each shard every `pace` and makes
//! at most one move ([`next_move`]):
//!
//! 1. **Split** the busiest shard whose calls exceed [`Thresholds::split_above`] even
//!    without its busiest grain, in place (ADR 0003); a later move takes one half away. A
//!    split cannot divide one grain's calls, so they do not count toward it: a shard whose
//!    calls are mostly one grain's does not split, and balancing cannot spread that grain.
//! 2. **Move by load**: when the most and the least loaded active nodes differ by more
//!    than [`Thresholds::tolerance_percent`] of the mean node load, hand the busiest
//!    shard whose calls are below that difference from the one to the other, which
//!    narrows the gap.
//! 3. **Move by count** while the cluster is idle, below [`Thresholds::idle_below`] calls:
//!    from the node owning the most shards to the one owning the fewest, until the counts
//!    differ by at most one, so a node that joins takes its share before traffic arrives.
//!
//! Moves go through a graceful Handoff (`raftor-handoff` completes it); none starts while
//! another is in flight. A shard moves only to a node at least as new as its owner
//! ([`ControlState::at_least_as_new`]), so during a rolling upgrade shards flow toward the
//! new build (issue #123). Shards of a dead node are the crash path's: until they are
//! reassigned, nothing moves.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::time::Duration;

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::Load;
use raftor_domain::control::NodeId;
use raftor_domain::control::ShardLoads;
use raftor_rt::Runtime;

/// One balancing step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Move {
    /// Split the shard starting at `shard` in place.
    Split {
        /// The shard's first hash.
        shard: u64,
    },
    /// Hand the shard starting at `shard` off to node `to`.
    Handoff {
        /// The shard's first hash.
        shard: u64,
        /// The new owner.
        to: NodeId,
    },
}

/// When [`next_move`] acts. Every figure counts calls over one `pace` of [`run`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Thresholds {
    /// A shard is split when its calls apart from its busiest grain's exceed this.
    pub split_above: u64,
    /// Below this many calls in the whole cluster, shard counts are balanced instead of
    /// loads.
    pub idle_below: u64,
    /// The difference between the most and the least loaded node, in percent of the mean
    /// node load, above which a shard moves.
    pub tolerance_percent: u64,
}

impl Default for Thresholds {
    /// Split above 25 000 calls per pace, idle below 100 calls per pace, and move when the
    /// loads differ by more than a fifth of the mean.
    fn default() -> Self {
        Self {
            split_above: 25_000,
            idle_below: 100,
            tolerance_percent: 20,
        }
    }
}

/// Balance shards, forever, while this node leads: every `pace`, read the load from
/// `loads` and make at most one [`next_move`]. Errors are logged and the next check tries
/// again.
pub async fn run(
    local: &dyn ControlNode,
    loads: &dyn ShardLoads,
    runtime: &dyn Runtime,
    pace: Duration,
) {
    loop {
        runtime.sleep(pace).await;
        if local.leader_view().is_none() {
            continue;
        }

        let load = loads.shard_loads().await;
        // Asking took a while; a node that lost the lead meanwhile leaves the move to the
        // new leader.
        if local.leader_view().is_none() {
            continue;
        }

        let Some(step) = next_move(&local.current(), &load, Thresholds::default()) else {
            continue;
        };
        let result = match step {
            Move::Split { shard } => {
                tracing::info!(
                    shard = format_args!("{shard:#018x}"),
                    "splitting a busy shard"
                );
                local.split(shard).await
            }
            Move::Handoff { shard, to } => {
                let span = tracing::info_span!(
                    "balance",
                    shard = format_args!("{shard:#018x}"),
                    to = to.0
                );
                let _entered = span.enter();
                local.begin_handoff(shard, to).await
            }
        };
        if let Err(error) = result {
            tracing::warn!(%error, ?step, "a balancing move failed");
        }
    }
}

/// The next balancing move in `state` under the load `loads` (by shard, see the crate
/// docs). `None` while a Handoff is in flight, while a dead node still owns shards, or
/// once the cluster is balanced. Ties go to the lower node id and the lower shard.
#[must_use]
pub fn next_move(
    state: &ControlState,
    loads: &BTreeMap<u64, Load>,
    thresholds: Thresholds,
) -> Option<Move> {
    if state.shards().any(|shard| shard.moving_to.is_some()) {
        return None;
    }

    let owned = owned(state)?;
    let calls = |shard: u64| loads.get(&shard).map_or(0, |load| load.calls);
    if let Some(shard) = busy_shard(state, loads, thresholds.split_above) {
        return Some(Move::Split { shard });
    }

    let total = owned
        .values()
        .flatten()
        .fold(0_u64, |sum, &s| sum.saturating_add(calls(s)));
    if total < thresholds.idle_below {
        return by_count(state, &owned);
    }

    by_load(state, &owned, calls, total, thresholds.tolerance_percent)
}

/// The shards of each active node that takes shards ([`ControlState::takes_shards`]), by
/// first hash, ascending; `None` when another node owns a shard, which the crash path
/// reassigns first.
fn owned(state: &ControlState) -> Option<BTreeMap<NodeId, Vec<u64>>> {
    let mut owned: BTreeMap<NodeId, Vec<u64>> = state
        .members()
        .filter(|&(node, _)| state.takes_shards(node))
        .map(|(node, _)| (node, Vec::new()))
        .collect();
    for shard in state.shards() {
        owned.get_mut(&shard.owner)?.push(shard.first);
    }

    Some(owned)
}

/// The busiest shard with more calls than `split_above` apart from its busiest grain's,
/// and a range that can split.
fn busy_shard(state: &ControlState, loads: &BTreeMap<u64, Load>, split_above: u64) -> Option<u64> {
    loads
        .iter()
        .filter(|(_, load)| load.calls.saturating_sub(load.hottest) > split_above)
        .filter(|&(&first, _)| {
            // A replicated shard is not split (ADR 0015).
            state.replicas(first).is_none()
                && state
                    .shard(first)
                    .is_some_and(|shard| shard.first < shard.last)
        })
        .max_by_key(|&(&first, load)| (load.calls, std::cmp::Reverse(first)))
        .map(|(&first, _)| first)
}

/// Each active node, by `measure` of its shards descending (the lower id first on a tie),
/// paired with the node least by `measure` among the others at least as new as it
/// ([`ControlState::at_least_as_new`]) that may own one of its shards
/// ([`ControlState::may_own`]); a node without such a peer is left out. Trying a
/// source after the fullest lets older nodes balance among themselves while the newest
/// holds the most shards, which may not flow back to them.
fn pairs<'a>(
    state: &ControlState,
    owned: &'a BTreeMap<NodeId, Vec<u64>>,
    measure: impl Fn(&[u64]) -> u64,
) -> Vec<(&'a [u64], NodeId, u64)> {
    let mut sources: Vec<(&NodeId, &Vec<u64>)> = owned.iter().collect();
    sources.sort_by_key(|&(node, shards)| (std::cmp::Reverse(measure(shards)), *node));

    sources
        .into_iter()
        .filter_map(|(&source, shards)| {
            let may_take = |node: NodeId| shards.iter().any(|&shard| state.may_own(shard, node));
            let (&target, target_shards) = owned
                .iter()
                .filter(|&(&node, _)| node != source && state.at_least_as_new(node, source))
                .filter(|&(&node, _)| may_take(node))
                .min_by_key(|&(node, shards)| (measure(shards), *node))?;
            let gap = measure(shards).saturating_sub(measure(target_shards));
            Some((shards.as_slice(), target, gap))
        })
        .collect()
}

/// A move from the node owning the most shards to the one owning the fewest of those at
/// least as new, while they differ by more than one; the shard moved is its owner's last
/// that the target may own ([`ControlState::may_own`]). When that pair is balanced, or has
/// no such shard, the next fullest node is tried.
fn by_count(state: &ControlState, owned: &BTreeMap<NodeId, Vec<u64>>) -> Option<Move> {
    let count = |shards: &[u64]| u64::try_from(shards.len()).unwrap_or(u64::MAX);
    pairs(state, owned, count)
        .into_iter()
        .filter(|&(_, _, gap)| gap > 1)
        .find_map(|(shards, to, _)| {
            let shard = *shards
                .iter()
                .rev()
                .find(|&&shard| state.may_own(shard, to))?;
            Some(Move::Handoff { shard, to })
        })
}

/// A move from the most to the least loaded node at least as new, when their calls differ
/// by more than `tolerance_percent` of the mean node load, `total` over the nodes: of the
/// busiest shard whose calls are below the difference, so that the move narrows it. When
/// that pair has no such shard or is within the tolerance, the next busiest node is tried.
fn by_load(
    state: &ControlState,
    owned: &BTreeMap<NodeId, Vec<u64>>,
    calls: impl Fn(u64) -> u64,
    total: u64,
    tolerance_percent: u64,
) -> Option<Move> {
    let load_of = |shards: &[u64]| {
        shards
            .iter()
            .fold(0_u64, |sum, &s| sum.saturating_add(calls(s)))
    };
    let nodes = u64::try_from(owned.len()).unwrap_or(u64::MAX);
    let tolerated = total.saturating_mul(tolerance_percent);

    pairs(state, owned, load_of)
        .into_iter()
        .filter(|&(_, _, gap)| gap.saturating_mul(nodes).saturating_mul(100) > tolerated)
        .find_map(|(shards, to, gap)| {
            let shard = shards
                .iter()
                .copied()
                .filter(|&shard| (1..gap).contains(&calls(shard)) && state.may_own(shard, to))
                .max_by_key(|&shard| (calls(shard), std::cmp::Reverse(shard)))?;
            Some(Move::Handoff { shard, to })
        })
}

#[cfg(test)]
mod tests {
    //! Which shard moves where.

    use raftor_domain::InterfaceId;
    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::Settings;
    use raftor_domain::control::Versions;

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
            while let Some(step) = self.next(&BTreeMap::new()) {
                self.step(step);
            }
        }

        /// The next move under `loads`, with test thresholds.
        fn next(&self, loads: &BTreeMap<u64, Load>) -> Option<Move> {
            next_move(&self.state, loads, THRESHOLDS)
        }

        /// Make `step`, completing a Handoff at once, after checking that no second move
        /// is offered while it is in flight.
        fn step(&mut self, step: Move) {
            match step {
                Move::Split { shard } => self.apply(Command::Split { shard }),
                Move::Handoff { shard, to } => {
                    self.apply(Command::BeginHandoff { shard, to });
                    assert_eq!(self.next(&BTreeMap::new()), None, "a second move in flight");
                    self.apply(Command::CompleteHandoff { shard });
                }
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

    /// Thresholds small enough for hand-written loads.
    const THRESHOLDS: Thresholds = Thresholds {
        split_above: 1_000,
        idle_below: 10,
        tolerance_percent: 20,
    };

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
        assert_eq!(founded(&[]).next(&BTreeMap::new()), None);
    }

    /// The founder's shards spread evenly over three nodes, one Handoff at a time.
    #[test]
    fn shards_spread_evenly() {
        let mut log = founded(&[2, 3]);
        let first = log.next(&BTreeMap::new()).unwrap();
        assert!(
            matches!(first, Move::Handoff { to: NodeId(2), .. }),
            "the emptiest node, lowest id first: {first:?}"
        );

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

    /// Replicated shards move only among their replicas, and do not split (ADR 0015).
    #[test]
    fn replicated_shards_balance_among_replicas() {
        let mut log = founded(&[2, 3, 4]);
        let firsts = shards_of(&log, 1);
        for &shard in &firsts {
            log.apply(Command::Replicate {
                shard,
                replicas: [1, 2, 3].map(NodeId).into(),
            });
        }
        let busy_move = log.next(&busy(&firsts[..1], 5_000));
        assert!(
            !matches!(busy_move, Some(Move::Split { .. })),
            "{busy_move:?}"
        );

        log.settle();
        let counts = log.counts();
        assert_eq!(counts.get(&NodeId(4)), None, "{counts:?}");
        let held: Vec<usize> = [1, 2, 3].map(|node| counts[&NodeId(node)]).into();
        assert!(
            held.iter().all(|&count| count.abs_diff(85) <= 1),
            "{counts:?}"
        );
    }

    /// Nothing moves while a dead node still owns shards; the crash path goes first.
    #[test]
    fn waits_for_the_crash_path() {
        let mut log = founded(&[2, 3]);
        log.apply(Command::Dead { node: NodeId(1) });
        assert_eq!(log.next(&BTreeMap::new()), None);
    }

    /// The shards of `node`, by first hash.
    fn shards_of(log: &Log, node: u64) -> Vec<u64> {
        log.state
            .shards()
            .filter(|shard| shard.owner == NodeId(node))
            .map(|shard| shard.first)
            .collect()
    }

    /// `calls` calls on each of `shards`, spread over many grains.
    fn busy(shards: &[u64], calls: u64) -> BTreeMap<u64, Load> {
        shards
            .iter()
            .map(|&shard| (shard, Load { calls, hottest: 1 }))
            .collect()
    }

    /// A shard over the threshold splits, and a later move takes a half to another node.
    #[test]
    fn a_busy_shard_splits_and_spreads() {
        let mut log = founded(&[2, 3]);
        log.settle();
        let hot = shards_of(&log, 1)[0];
        let loads = busy(&[hot], 2_000);

        assert_eq!(log.next(&loads), Some(Move::Split { shard: hot }));
        log.step(Move::Split { shard: hot });
        let upper = log.state.shard(hot).unwrap().last.wrapping_add(1);

        let halves = busy(&[hot, upper], 900);
        while let Some(step) = log.next(&halves) {
            assert!(matches!(step, Move::Handoff { .. }), "{step:?}");
            log.step(step);
        }
        let owner = |first| log.state.shard(first).unwrap().owner;
        assert_ne!(owner(hot), owner(upper), "the halves share a node");
    }

    /// Node 1 founds and states `founder` as its newest version of interface 7; node 2
    /// joins and states `joiner`.
    fn upgrading(founder: u16, joiner: u16) -> Log {
        let mut log = founded(&[2]);
        for (node, max) in [(1, founder), (2, joiner)] {
            log.apply(Command::Serve {
                node: NodeId(node),
                interface: InterfaceId(7),
                versions: Versions { min: 1, max },
            });
        }
        log
    }

    /// Shards flow to a newer node, never to an older one (issue #123).
    #[test]
    fn shards_move_only_toward_newer_builds() {
        let mut older = upgrading(2, 1);
        assert_eq!(older.next(&BTreeMap::new()), None, "node 2 is older");

        let mut newer = upgrading(1, 2);
        newer.settle();
        assert_eq!(newer.counts().get(&NodeId(2)), Some(&128));

        older.apply(Command::Serve {
            node: NodeId(2),
            interface: InterfaceId(7),
            versions: Versions { min: 1, max: 2 },
        });
        older.settle();
        assert_eq!(
            older.counts().get(&NodeId(2)),
            Some(&128),
            "restarted on the new build"
        );

        // Newer, but no longer accepting version 1, which node 1's callers still use.
        let mut dropped = upgrading(1, 1);
        dropped.apply(Command::Serve {
            node: NodeId(2),
            interface: InterfaceId(7),
            versions: Versions { min: 2, max: 3 },
        });
        assert_eq!(
            dropped.next(&BTreeMap::new()),
            None,
            "node 2 refuses version 1"
        );
    }

    /// While the newest node owns the most shards, which may not flow back to older
    /// nodes, the older nodes still balance among themselves.
    #[test]
    fn older_nodes_balance_while_the_newest_is_fullest() {
        let mut log = founded(&[2, 3]);
        log.settle();
        for shard in shards_of(&log, 3) {
            log.apply(Command::Assign {
                shard,
                owner: NodeId(1),
            });
        }
        for (node, max) in [(1, 2), (2, 1), (3, 1)] {
            log.apply(Command::Serve {
                node: NodeId(node),
                interface: InterfaceId(7),
                versions: Versions { min: 1, max },
            });
        }

        let step = log.next(&BTreeMap::new());
        let from_two = shards_of(&log, 2);
        assert!(
            matches!(step, Some(Move::Handoff { shard, to: NodeId(3) }) if from_two.contains(&shard)),
            "{step:?}"
        );
    }

    /// A node that joined but has stated nothing yet is no target for a stating owner.
    #[test]
    fn a_silent_node_is_no_target() {
        let mut log = founded(&[2]);
        log.apply(Command::Serve {
            node: NodeId(1),
            interface: InterfaceId(7),
            versions: Versions { min: 1, max: 1 },
        });

        assert_eq!(log.next(&BTreeMap::new()), None);
    }

    /// A node that has not stated an interface its owner serves yet is no target.
    #[test]
    fn an_unstated_interface_is_no_match() {
        let mut log = upgrading(1, 1);
        log.apply(Command::Serve {
            node: NodeId(1),
            interface: InterfaceId(8),
            versions: Versions { min: 1, max: 1 },
        });

        assert_eq!(log.next(&BTreeMap::new()), None);
    }

    /// A shard whose calls nearly all go to one grain does not split, even with a second
    /// grain called.
    #[test]
    fn one_hot_grain_does_not_split() {
        let mut log = founded(&[2]);
        log.settle();
        let hot = shards_of(&log, 1)[0];
        let loads = BTreeMap::from([(
            hot,
            Load {
                calls: 5_001,
                hottest: 5_000,
            },
        )]);

        assert!(!matches!(log.next(&loads), Some(Move::Split { .. })));
    }

    /// A node that joins a large cluster under even load receives shards: the tolerance
    /// follows the mean node load, not the cluster's.
    #[test]
    fn a_new_node_gets_load_in_a_large_cluster() {
        let mut log = founded(&[2, 3, 4, 5]);
        log.settle();
        log.apply(Command::Join { node: NodeId(6) });
        let all: Vec<u64> = log.state.shards().map(|shard| shard.first).collect();
        let loads = busy(&all, 10);

        let first = log.next(&loads);
        assert!(
            matches!(first, Some(Move::Handoff { to: NodeId(6), .. })),
            "{first:?}"
        );

        // A shard's load moves with it, so the loads stay valid as the moves run.
        while let Some(step) = log.next(&loads) {
            log.step(step);
        }
        let per_node: Vec<u64> = (1..=6)
            .map(|node| u64::try_from(shards_of(&log, node).len()).unwrap() * 10)
            .collect();
        let (min, max) = (
            per_node.iter().min().unwrap(),
            per_node.iter().max().unwrap(),
        );
        let total: u64 = per_node.iter().sum();
        assert!((max - min) * 6 * 100 <= total * 20, "{per_node:?}");
    }

    /// With balanced counts but skewed load, shards move from the busy node until the
    /// loads are within the tolerance, and each move narrows the gap.
    #[test]
    fn skewed_load_moves_shards() {
        let mut log = founded(&[2]);
        log.settle();
        let loads = busy(&shards_of(&log, 1), 10);
        let load_of = |log: &Log, node| {
            shards_of(log, node)
                .iter()
                .map(|shard| loads.get(shard).map_or(0, |load| load.calls))
                .sum::<u64>()
        };

        let mut gap = load_of(&log, 1).abs_diff(load_of(&log, 2));
        while let Some(step) = log.next(&loads) {
            log.step(step);
            let narrower = load_of(&log, 1).abs_diff(load_of(&log, 2));
            assert!(narrower < gap, "{narrower} after {gap}");
            gap = narrower;
        }

        let total = load_of(&log, 1) + load_of(&log, 2);
        assert!(gap * 2 * 100 <= total * 20, "{gap} of {total}");
        assert!(load_of(&log, 2) > 0);
    }

    /// Below the idle threshold, counts rule as before.
    #[test]
    fn an_idle_cluster_balances_counts() {
        let mut log = founded(&[2]);
        let loads = busy(&shards_of(&log, 1)[..1], 1);
        assert!(matches!(
            log.next(&loads),
            Some(Move::Handoff { to: NodeId(2), .. })
        ));
        log.settle();
        assert_eq!(log.next(&loads), None);
    }
}
