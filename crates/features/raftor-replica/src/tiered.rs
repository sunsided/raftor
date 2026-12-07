//! [`Tiered`]: the Grain State of some grain types in replica groups, of the rest in
//! another provider (ADR 0015: a grain type picks the tier by configuration).

use std::collections::BTreeSet;
use std::sync::Arc;

use raftor_domain::BoxFuture;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainTypeId;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;

/// Dispatches each record by its grain type: the replicated types to the replica groups,
/// every other type to the other provider.
///
/// A replicated type never falls back to the other provider. On a shard without a replica
/// set, or on a node that is not its replica, the groups refuse with
/// [`StorageError::Unavailable`]: a fallback would start the grain from an empty record
/// and overwrite the replicated one later.
pub struct Tiered {
    /// The grain types whose records live in the replica groups.
    replicated: BTreeSet<GrainTypeId>,
    /// The replica groups.
    groups: Arc<dyn GrainStorage>,
    /// Where every other grain type's records live.
    other: Arc<dyn GrainStorage>,
}

impl Tiered {
    /// Keep the records of `replicated` in `groups`, and every other type's in `other`.
    #[must_use]
    pub fn new(
        replicated: BTreeSet<GrainTypeId>,
        groups: Arc<dyn GrainStorage>,
        other: Arc<dyn GrainStorage>,
    ) -> Self {
        Self {
            replicated,
            groups,
            other,
        }
    }

    /// The provider that keeps the record of `id`.
    fn tier(&self, id: &GrainId) -> &dyn GrainStorage {
        if self.replicated.contains(&id.type_id) {
            &*self.groups
        } else {
            &*self.other
        }
    }
}

impl GrainStorage for Tiered {
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        self.tier(id).read(id)
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        self.tier(id).write(id, data, expected, epoch)
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.tier(id).clear(id, expected)
    }

    /// As the other provider: the replica groups keep their records on several nodes.
    fn single_node_only(&self) -> bool {
        self.other.single_node_only()
    }
}
