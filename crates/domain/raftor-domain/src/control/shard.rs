//! One shard of the table: a hash range, its owner and its epoch.

use serde::Deserialize;
use serde::Serialize;

use crate::Epoch;
use crate::control::NodeId;

/// How many shards a new cluster starts with (ADR 0003).
pub const INITIAL_SHARDS: usize = 256;

/// A contiguous range of the shard-hash space and who serves it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shard {
    /// The first hash in the range; also the shard's key in the table.
    pub first: u64,
    /// The last hash in the range, inclusive; never below `first`.
    pub last: u64,
    /// The Shard Owner.
    pub owner: NodeId,
    /// The log index of the command that last assigned or split the shard; see
    /// [`ControlState::assigned`](crate::control::ControlState::assigned) for the last
    /// assignment alone.
    pub epoch: Epoch,
    /// The node a Handoff is moving the shard to; `None` when no Handoff is running.
    pub moving_to: Option<NodeId>,
}

impl Shard {
    /// Whether `hash` falls in the shard's range.
    #[must_use]
    pub fn contains(&self, hash: u64) -> bool {
        (self.first..=self.last).contains(&hash)
    }

    /// Whether `node` owns the shard or is receiving it.
    #[must_use]
    pub fn involves(&self, node: NodeId) -> bool {
        self.owner == node || self.moving_to == Some(node)
    }

    /// The last hash of the lower half a split leaves: the midpoint of the range, rounded
    /// down. Hashes up to it stay in this shard; the ones above go to the upper half.
    #[must_use]
    pub fn split_point(&self) -> u64 {
        self.first.midpoint(self.last)
    }

    /// Split the shard in two and return the upper half.
    ///
    /// The shard keeps the lower half of its range. Its epoch becomes `epoch`. The upper half
    /// has the same owner and also has `epoch`. A range of one hash cannot split: the method
    /// then returns `None` and changes nothing.
    pub(crate) fn split(&mut self, epoch: Epoch) -> Option<Self> {
        let mid = self.split_point();
        let upper_first = mid.checked_add(1).filter(|&first| first <= self.last)?;
        let upper = Self {
            first: upper_first,
            last: self.last,
            owner: self.owner,
            epoch,
            moving_to: None,
        };
        self.last = mid;
        self.epoch = epoch;

        Some(upper)
    }
}

/// The [`INITIAL_SHARDS`] equal shards of a new cluster, owned by `owner` under `epoch`.
pub(crate) fn initial(owner: NodeId, epoch: Epoch) -> impl Iterator<Item = Shard> {
    // 256 shards: the top byte of the hash picks the shard, the rest spans its range.
    (0..=u8::MAX).map(move |top| {
        let first = u64::from_be_bytes([top, 0, 0, 0, 0, 0, 0, 0]);
        Shard {
            first,
            last: first | (u64::MAX >> 8),
            owner,
            epoch,
            moving_to: None,
        }
    })
}
