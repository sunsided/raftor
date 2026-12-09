//! [`Directory`]: where the grains of the shards a node owns run, with a count per host.

use std::collections::HashMap;

use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::control::NodeId;

/// Where each grain of the shards this node owns runs, with the assignment Epoch and
/// generation it was placed under, and how many entries name each host.
///
/// Every change goes through it, so the counts always match the entries, and a
/// least-loaded placement reads them instead of counting the whole directory under the
/// book's lock.
#[derive(Debug, Default)]
pub(super) struct Directory {
    /// The entries; one of another assignment Epoch than its shard's is void.
    entries: HashMap<GrainId, (NodeId, Epoch, u64)>,
    /// How many entries, void ones included, name each host; a host with none is absent.
    load: HashMap<NodeId, usize>,
}

impl Directory {
    /// The entry of `grain`.
    pub(super) fn get(&self, grain: &GrainId) -> Option<&(NodeId, Epoch, u64)> {
        self.entries.get(grain)
    }

    /// Place `grain` as `entry`, replacing its entry if any.
    pub(super) fn insert(&mut self, grain: GrainId, entry: (NodeId, Epoch, u64)) {
        count(&mut self.load, entry.0, true);
        if let Some((old, ..)) = self.entries.insert(grain, entry) {
            count(&mut self.load, old, false);
        }
    }

    /// Drop the entry of `grain`.
    pub(super) fn remove(&mut self, grain: &GrainId) {
        if let Some((old, ..)) = self.entries.remove(grain) {
            count(&mut self.load, old, false);
        }
    }

    /// Keep only the entries for which `keep` holds.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&GrainId, &(NodeId, Epoch, u64)) -> bool) {
        let load = &mut self.load;
        self.entries.retain(|grain, entry| {
            let kept = keep(grain, entry);
            if !kept {
                count(load, entry.0, false);
            }
            kept
        });
    }

    /// The hosts that entries name, each once.
    pub(super) fn hosts(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.load.keys().copied()
    }

    /// How many entries name `node`.
    pub(super) fn load(&self, node: NodeId) -> usize {
        self.load.get(&node).copied().unwrap_or(0)
    }
}

/// Count one more entry on `node` in `load`, or one fewer.
fn count(load: &mut HashMap<NodeId, usize>, node: NodeId, more: bool) {
    let count = load.entry(node).or_default();
    if more {
        *count = count.saturating_add(1);
    } else {
        debug_assert!(*count > 0, "an entry on {node:?} that was never counted");
        *count = count.saturating_sub(1);
        if *count == 0 {
            load.remove(&node);
        }
    }
}

#[cfg(test)]
mod tests {
    //! The counts follow every change.

    use raftor_domain::GrainKey;
    use raftor_domain::GrainTypeId;

    use super::*;

    /// The grain with key `key`.
    fn grain(key: u64) -> GrainId {
        GrainId::new(GrainTypeId(9), GrainKey::from_u64(key))
    }

    /// The counts of `directory`, recounted from its entries.
    fn recount(directory: &Directory) -> HashMap<NodeId, usize> {
        let mut load = HashMap::new();
        for (node, ..) in directory.entries.values() {
            count(&mut load, *node, true);
        }
        load
    }

    /// After places, moves, re-placements, removals and a prune, the counts match a full
    /// recount.
    #[test]
    fn counts_match_a_recount() {
        let mut directory = Directory::default();
        let (one, two) = (Epoch(1), Epoch(2));
        for key in 1..=6 {
            directory.insert(grain(key), (NodeId(key % 3), one, key));
        }
        directory.insert(grain(1), (NodeId(2), one, 7));
        directory.insert(grain(2), (NodeId(2), one, 8));
        directory.insert(grain(7), (NodeId(4), two, 9));
        directory.remove(&grain(3));
        directory.remove(&grain(99));
        assert_eq!(directory.load, recount(&directory));
        assert_eq!(directory.load(NodeId(2)), 3);

        directory.retain(|_, (_, epoch, _)| *epoch == two);
        assert_eq!(directory.load, recount(&directory));
        assert_eq!(directory.load, HashMap::from([(NodeId(4), 1)]));
        assert_eq!(directory.hosts().collect::<Vec<_>>(), [NodeId(4)]);
        assert_eq!(directory.load(NodeId(1)), 0);
    }
}
