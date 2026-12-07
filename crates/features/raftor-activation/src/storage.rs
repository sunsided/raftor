//! The in-memory [`GrainStorage`] and [`ReminderStorage`] provider (ADR 0007).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::MutexGuard;

use raftor_domain::BoxFuture;
use raftor_domain::Epoch;
use raftor_domain::Etag;
use raftor_domain::GrainId;
use raftor_domain::GrainStorage;
use raftor_domain::StorageError;
use raftor_domain::reminder::Reminder;
use raftor_domain::reminder::ReminderStorage;
use raftor_domain::storage::Stored;
use raftor_domain::storage::check_write;

/// Where a reminder is kept: its grain's shard hash first, so a scan of a hash range is a
/// range of the map.
type ReminderKey = (u64, GrainId, String);

/// Grain State and reminders kept in memory: lost when the process exits, shared by every
/// clone of the [`std::sync::Arc`] that holds it.
///
/// Applies the same conditional-write rule as every provider
/// ([`raftor_domain::storage::check_write`]).
#[derive(Debug, Default)]
pub struct MemoryStorage {
    /// The current record of every grain that has one.
    records: Mutex<HashMap<GrainId, Stored>>,
    /// Every reminder: its period and due time, in milliseconds, and its writer's Epoch.
    reminders: Mutex<BTreeMap<ReminderKey, (u64, u64, Epoch)>>,
}

impl MemoryStorage {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Lock the records; no code panics while holding the lock.
    fn records(&self) -> MutexGuard<'_, HashMap<GrainId, Stored>> {
        self.records.lock().expect("storage lock never poisoned")
    }

    /// Lock the reminders; no code panics while holding the lock.
    fn reminders(&self) -> MutexGuard<'_, BTreeMap<ReminderKey, (u64, u64, Epoch)>> {
        self.reminders.lock().expect("storage lock never poisoned")
    }
}

/// The map key of the reminder `name` of `grain`.
fn reminder_key(grain: &GrainId, name: &str) -> ReminderKey {
    (grain.shard_hash(), grain.clone(), name.to_owned())
}

impl ReminderStorage for MemoryStorage {
    fn save(&self, reminder: Reminder) -> BoxFuture<'_, Result<(), StorageError>> {
        let key = reminder_key(&reminder.grain, &reminder.name);
        let mut reminders = self.reminders();
        let result = fence(reminders.get(&key), reminder.epoch).map(|()| {
            let value = (reminder.period_ms, reminder.due_ms, reminder.epoch);
            reminders.insert(key, value);
        });
        drop(reminders);

        Box::pin(async move { result })
    }

    fn remove<'a>(
        &'a self,
        grain: &'a GrainId,
        name: &'a str,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let key = reminder_key(grain, name);
        let mut reminders = self.reminders();
        let result = fence(reminders.get(&key), epoch).map(|()| {
            reminders.remove(&key);
        });
        drop(reminders);

        Box::pin(async move { result })
    }

    fn advance<'a>(
        &'a self,
        grain: &'a GrainId,
        name: &'a str,
        fired_ms: u64,
        next_ms: u64,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        let moved = {
            let mut reminders = self.reminders();
            match reminders.get_mut(&reminder_key(grain, name)) {
                Some((_, due, _)) if *due == fired_ms => {
                    *due = next_ms;
                    true
                }
                _ => false,
            }
        };

        Box::pin(async move { Ok(moved) })
    }

    fn scan(&self, first: u64, last: u64) -> BoxFuture<'_, Result<Vec<Reminder>, StorageError>> {
        let found = self
            .reminders()
            .iter()
            .filter(|((hash, ..), _)| (first..=last).contains(hash))
            .map(|((_, grain, name), &(period_ms, due_ms, epoch))| Reminder {
                grain: grain.clone(),
                name: name.clone(),
                period_ms,
                due_ms,
                epoch,
            })
            .collect();

        Box::pin(async move { Ok(found) })
    }
}

/// Refuse a reminder write under `epoch` when the `stored` one has a newer Epoch.
fn fence(stored: Option<&(u64, u64, Epoch)>, epoch: Epoch) -> Result<(), StorageError> {
    match stored {
        Some(&(.., stored)) if stored > epoch => Err(StorageError::Conflict { stored: None }),
        _ => Ok(()),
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

    use raftor_domain::reminder;
    use raftor_domain::storage::conformance;

    use super::MemoryStorage;

    /// The in-memory provider passes the suite, stale-Epoch fencing included (AC-1 of E5).
    #[tokio::test(start_paused = true)]
    async fn passes_the_conformance_suite() {
        assert_eq!(conformance::run(&MemoryStorage::new()).await, Ok(()));
    }

    /// The in-memory provider passes the reminder suite.
    #[tokio::test(start_paused = true)]
    async fn passes_the_reminder_suite() {
        let storage = MemoryStorage::new();
        assert_eq!(reminder::conformance::run(&storage).await, Ok(()));
    }
}
