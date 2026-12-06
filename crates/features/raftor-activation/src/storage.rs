//! The in-memory [`GrainStorage`] provider (ADR 0007).

use std::collections::HashMap;
use std::sync::Mutex;

use raftor_domain::BoxFuture;
use raftor_domain::Epoch;
use raftor_domain::Etag;
use raftor_domain::GrainId;
use raftor_domain::GrainStorage;
use raftor_domain::StorageError;
use raftor_domain::storage::Stored;
use raftor_domain::storage::check_write;

/// Grain State kept in memory: lost when the process exits, shared by every clone of the
/// [`std::sync::Arc`] that holds it.
///
/// Applies the same conditional-write rule as every provider
/// ([`raftor_domain::storage::check_write`]).
#[derive(Debug, Default)]
pub struct MemoryStorage {
    /// The current record of every grain that has one.
    records: Mutex<HashMap<GrainId, Stored>>,
}

impl MemoryStorage {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Lock the records; no code panics while holding the lock.
    fn records(&self) -> std::sync::MutexGuard<'_, HashMap<GrainId, Stored>> {
        self.records.lock().expect("storage lock never poisoned")
    }
}

impl GrainStorage for MemoryStorage {
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        let record = self.records().get(id).cloned();

        Box::pin(async move { Ok(record) })
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        let result = {
            let mut records = self.records();
            let stored = records.get(id).map(|record| record.etag);
            check_write(stored, expected, epoch).inspect(|&etag| {
                records.insert(id.clone(), Stored { data, etag });
            })
        };

        Box::pin(async move { result })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let result = {
            let mut records = self.records();
            let stored = records.get(id).map(|record| record.etag);
            if stored == Some(expected) {
                records.remove(id);
                Ok(())
            } else {
                Err(StorageError::Conflict { stored })
            }
        };

        Box::pin(async move { result })
    }
}

#[cfg(test)]
mod tests {
    //! The in-memory provider against the shared conformance suite.

    use raftor_domain::storage::conformance;

    use super::MemoryStorage;

    /// The in-memory provider passes the suite, stale-Epoch fencing included (AC-1 of E5).
    #[tokio::test(start_paused = true)]
    async fn passes_the_conformance_suite() {
        assert_eq!(conformance::run(&MemoryStorage::new()).await, Ok(()));
    }
}
