//! Grain State storage providers (ADR 0007).
//!
//! [`FjallStorage`] keeps each grain's record, and its reminders, in a fjall database on the
//! node's disk. It
//! suits a single node: the runtime refuses it in a cluster of more than one node, since a
//! Shard that moves would leave its state behind.

#![forbid(unsafe_code)]

/// The fjall version this crate uses, for a caller that passes its own
/// [`Database`] to [`FjallStorage::new`].
pub use fjall;

use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::sync::MutexGuard;

use fjall::Database;
use fjall::Keyspace;
use fjall::KeyspaceCreateOptions;
use fjall::PersistMode;
use raftor_domain::BoxFuture;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::reminder::Reminder;
use raftor_domain::reminder::ReminderStorage;
use raftor_domain::storage::Epoch;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;
use raftor_domain::storage::check_write;

/// The keyspace that holds the records.
const KEYSPACE: &str = "grains";

/// The keyspace that holds the reminders.
const REMINDERS: &str = "reminders";

/// The bytes of an [`Etag`] at the start of a stored value: epoch, then version, both
/// big-endian.
const ETAG_LEN: usize = 16;

/// A [`GrainStorage`] backed by a fjall database: one record per grain, in the `grains`
/// keyspace.
///
/// A record's key is the grain type id (big-endian) followed by the key's canonical bytes.
/// Its value is the [`Etag`] (16 bytes), then the data. Every write and clear is synced to
/// disk before it returns, so a committed turn survives a crash. The sync blocks the
/// calling thread, as the Raft log's does.
pub struct FjallStorage {
    /// The database, to sync its journal.
    db: Database,
    /// The records.
    grains: Keyspace,
    /// The reminders, by shard hash first (see [`reminder_key`]).
    reminders: Keyspace,
    /// Held across a conditional check and its write, so they are atomic per store.
    writing: Mutex<()>,
}

impl FjallStorage {
    /// Open or create the database at `path`.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the database or its keyspace, for example
    /// because another process holds it.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let db = Database::builder(path).open().map_err(io::Error::other)?;
        Self::new(db)
    }

    /// Keep the records in the `grains` keyspace of `db` and the reminders in `reminders`,
    /// creating them if absent. Others may share `db` under other keyspaces.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the keyspace.
    pub fn new(db: Database) -> io::Result<Self> {
        let grains = db
            .keyspace(KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;
        let reminders = db
            .keyspace(REMINDERS, KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;

        Ok(Self {
            db,
            grains,
            reminders,
            writing: Mutex::new(()),
        })
    }

    /// The stored record of `id`, if any.
    fn get(&self, id: &GrainId) -> Result<Option<Stored>, StorageError> {
        let Some(value) = self.grains.get(key(id)).map_err(unavailable)? else {
            return Ok(None);
        };

        decode(&value).map(Some)
    }

    /// The writer's lock. A panic while it was held cannot leave a record half written,
    /// since fjall writes a record at once, so a poisoned lock is taken over.
    fn lock(&self) -> MutexGuard<'_, ()> {
        self.writing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sync the journal to disk.
    fn sync(&self) -> Result<(), StorageError> {
        self.db.persist(PersistMode::SyncAll).map_err(unavailable)
    }

    /// Store `data` for `id` if the conditional write rule allows it.
    fn put(
        &self,
        id: &GrainId,
        data: &[u8],
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> Result<Etag, StorageError> {
        let etag = {
            let _writing = self.lock();
            let stored = self.get(id)?.map(|record| record.etag);
            let etag = check_write(stored, expected, epoch)?;
            self.grains
                .insert(key(id), encode(etag, data))
                .map_err(unavailable)?;
            etag
        };

        // Outside the lock, so other grains need not wait for this fsync. A later writer
        // that read this record syncs it with its own write, since the journal is one.
        self.sync()?;
        Ok(etag)
    }

    /// Delete the record of `id` if its version is `expected`.
    fn remove(&self, id: &GrainId, expected: Etag) -> Result<(), StorageError> {
        {
            let _writing = self.lock();
            let stored = self.get(id)?.map(|record| record.etag);
            if stored != Some(expected) {
                return Err(StorageError::Conflict { stored });
            }

            self.grains.remove(key(id)).map_err(unavailable)?;
        }

        self.sync()
    }
}

impl FjallStorage {
    /// Store `reminder` unless the stored one has a newer Epoch, and sync.
    fn put_reminder(&self, reminder: &Reminder) -> Result<(), StorageError> {
        let key = reminder_key(&reminder.grain, &reminder.name);
        {
            let _writing = self.lock();
            self.fence_reminder(&key, reminder.epoch)?;
            let value = reminder_value(reminder.period_ms, reminder.due_ms, reminder.epoch);
            self.reminders.insert(key, value).map_err(unavailable)?;
        }

        self.sync()
    }

    /// Delete the reminder `name` of `grain`, if there is one and it was not written under
    /// a newer Epoch than `epoch`, and sync.
    fn remove_reminder(
        &self,
        grain: &GrainId,
        name: &str,
        epoch: Epoch,
    ) -> Result<(), StorageError> {
        let key = reminder_key(grain, name);
        {
            let _writing = self.lock();
            self.fence_reminder(&key, epoch)?;
            self.reminders.remove(key).map_err(unavailable)?;
        }

        self.sync()
    }

    /// Refuse a write under `epoch` to the reminder at `key` when it has a newer Epoch.
    fn fence_reminder(&self, key: &[u8], epoch: Epoch) -> Result<(), StorageError> {
        let Some(value) = self.reminders.get(key).map_err(unavailable)? else {
            return Ok(());
        };
        let (.., stored) = decode_reminder(&value)?;
        if stored > epoch {
            return Err(StorageError::Conflict { stored: None });
        }

        Ok(())
    }

    /// Move the reminder from `fired_ms` to `next_ms` if it is still due then.
    fn move_reminder(
        &self,
        grain: &GrainId,
        name: &str,
        fired_ms: u64,
        next_ms: u64,
    ) -> Result<bool, StorageError> {
        let key = reminder_key(grain, name);
        {
            let _writing = self.lock();
            let Some(value) = self.reminders.get(&key).map_err(unavailable)? else {
                return Ok(false);
            };
            let (period_ms, due_ms, epoch) = decode_reminder(&value)?;
            if due_ms != fired_ms {
                return Ok(false);
            }

            let value = reminder_value(period_ms, next_ms, epoch);
            self.reminders.insert(key, value).map_err(unavailable)?;
        }

        self.sync()?;
        Ok(true)
    }

    /// The reminders whose grains hash into `first..=last`.
    fn scan_reminders(&self, first: u64, last: u64) -> Result<Vec<Reminder>, StorageError> {
        let start = first.to_be_bytes().to_vec();
        let range = match last.checked_add(1) {
            Some(end) => self.reminders.range(start..end.to_be_bytes().to_vec()),
            None => self.reminders.range(start..),
        };

        let mut found = Vec::new();
        for item in range {
            let (key, value) = item.into_inner().map_err(unavailable)?;
            let (grain, name) = decode_reminder_key(&key)?;
            let (period_ms, due_ms, epoch) = decode_reminder(&value)?;
            found.push(Reminder {
                grain,
                name,
                period_ms,
                due_ms,
                epoch,
            });
        }

        Ok(found)
    }
}

impl ReminderStorage for FjallStorage {
    fn save(&self, reminder: Reminder) -> BoxFuture<'_, Result<(), StorageError>> {
        Box::pin(async move { self.put_reminder(&reminder) })
    }

    fn remove<'a>(
        &'a self,
        grain: &'a GrainId,
        name: &'a str,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.remove_reminder(grain, name, epoch) })
    }

    fn advance<'a>(
        &'a self,
        grain: &'a GrainId,
        name: &'a str,
        fired_ms: u64,
        next_ms: u64,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        Box::pin(async move { self.move_reminder(grain, name, fired_ms, next_ms) })
    }

    fn scan(&self, first: u64, last: u64) -> BoxFuture<'_, Result<Vec<Reminder>, StorageError>> {
        Box::pin(async move { self.scan_reminders(first, last) })
    }
}

impl GrainStorage for FjallStorage {
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        Box::pin(async move { self.get(id) })
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move { self.put(id, &data, expected, epoch) })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.remove(id, expected) })
    }

    fn single_node_only(&self) -> bool {
        true
    }
}

/// The key of `id`'s record: the type id, big-endian, then the key's canonical bytes. The
/// type id has a fixed width, so no two grains share a key.
fn key(id: &GrainId) -> Vec<u8> {
    let mut key = id.type_id.0.to_be_bytes().to_vec();
    key.extend_from_slice(id.key.as_bytes());
    key
}

/// The key of the reminder `name` of `grain`: the grain's shard hash, its type id, the
/// length of its key's canonical bytes (all big-endian), those bytes, then the name. The
/// hash comes first, so the reminders of a hash range are one key range.
fn reminder_key(grain: &GrainId, name: &str) -> Vec<u8> {
    let key = grain.key.as_bytes();
    let length = u32::try_from(key.len()).unwrap_or(u32::MAX);
    let mut bytes = Vec::with_capacity(
        16_usize
            .saturating_add(key.len())
            .saturating_add(name.len()),
    );
    bytes.extend_from_slice(&grain.shard_hash().to_be_bytes());
    bytes.extend_from_slice(&grain.type_id.0.to_be_bytes());
    bytes.extend_from_slice(&length.to_be_bytes());
    bytes.extend_from_slice(key);
    bytes.extend_from_slice(name.as_bytes());
    bytes
}

/// The grain and name in a reminder key that [`reminder_key`] wrote.
///
/// # Errors
///
/// [`StorageError::Unavailable`] for a key it did not write.
fn decode_reminder_key(bytes: &[u8]) -> Result<(GrainId, String), StorageError> {
    let corrupt = || StorageError::Unavailable("a stored reminder key is malformed".into());
    let (_hash, rest) = bytes.split_first_chunk::<8>().ok_or_else(corrupt)?;
    let (type_id, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
    let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
    let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| corrupt())?;
    let (key, name) = rest.split_at_checked(length).ok_or_else(corrupt)?;
    let name = String::from_utf8(name.to_vec()).map_err(|_| corrupt())?;
    let grain = GrainId::new(
        GrainTypeId(u32::from_be_bytes(*type_id)),
        GrainKey::from_canonical(key.to_vec()),
    );

    Ok((grain, name))
}

/// A stored reminder value: the period and the due time in milliseconds, then the
/// writer's Epoch, each big-endian.
fn reminder_value(period_ms: u64, due_ms: u64, epoch: Epoch) -> [u8; 24] {
    let mut value = [0; 24];
    for (slot, number) in value
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip([period_ms, due_ms, epoch.0])
    {
        slot.copy_from_slice(&number.to_be_bytes());
    }
    value
}

/// The period, due time and Epoch in a value that [`reminder_value`] wrote. A value
/// written before reminders carried an Epoch has none and reads as Epoch 0.
///
/// # Errors
///
/// [`StorageError::Unavailable`] for a value of another length.
fn decode_reminder(value: &[u8]) -> Result<(u64, u64, Epoch), StorageError> {
    let corrupt = || StorageError::Unavailable("a stored reminder is malformed".into());
    if value.len() != 16 && value.len() != 24 {
        return Err(corrupt());
    }
    let mut numbers = value
        .as_chunks::<8>()
        .0
        .iter()
        .copied()
        .map(u64::from_be_bytes);
    let mut next = || numbers.next().unwrap_or(0);

    Ok((next(), next(), Epoch(next())))
}

/// A stored value: `etag`, then `data`.
fn encode(etag: Etag, data: &[u8]) -> Vec<u8> {
    let mut value = Vec::with_capacity(ETAG_LEN.saturating_add(data.len()));
    value.extend_from_slice(&etag.epoch.0.to_be_bytes());
    value.extend_from_slice(&etag.version.to_be_bytes());
    value.extend_from_slice(data);
    value
}

/// The record in a stored value.
///
/// # Errors
///
/// [`StorageError::Unavailable`] when the value is shorter than an [`Etag`].
fn decode(value: &[u8]) -> Result<Stored, StorageError> {
    let corrupt = || StorageError::Unavailable("a stored record is shorter than its etag".into());
    let (etag, data) = value.split_first_chunk::<ETAG_LEN>().ok_or_else(corrupt)?;
    let (epoch, version) = etag.split_at(ETAG_LEN / 2);
    let number = |bytes: &[u8]| {
        bytes
            .try_into()
            .map(u64::from_be_bytes)
            .map_err(|_| corrupt())
    };

    Ok(Stored {
        data: data.to_vec(),
        etag: Etag {
            epoch: Epoch(number(epoch)?),
            version: number(version)?,
        },
    })
}

/// A fjall failure as [`StorageError::Unavailable`].
fn unavailable(error: impl std::fmt::Display) -> StorageError {
    StorageError::Unavailable(error.to_string())
}

#[cfg(test)]
mod tests {
    //! The provider against the storage contract, and across a reopen.

    use raftor_domain::GrainId;
    use raftor_domain::GrainTypeId;
    use raftor_domain::reminder;
    use raftor_domain::storage::Epoch;
    use raftor_domain::storage::GrainStorage as _;
    use raftor_domain::storage::conformance;

    use super::FjallStorage;
    use super::decode_reminder;
    use super::reminder_value;

    /// A value written before reminders carried an Epoch reads as Epoch 0; a new one keeps
    /// its Epoch.
    #[test]
    fn reminder_values_keep_their_epoch() {
        let mut legacy = [0; 16];
        legacy[7] = 3;
        legacy[15] = 9;
        let current = reminder_value(3, 9, Epoch(7));

        assert_eq!(decode_reminder(&legacy), Ok((3, 9, Epoch(0))));
        assert_eq!(decode_reminder(&current), Ok((3, 9, Epoch(7))));
        assert!(decode_reminder(&[0; 20]).is_err());
    }

    /// The provider passes the conformance suite (E7 AC-1).
    #[tokio::test]
    async fn passes_the_conformance_suite() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FjallStorage::open(dir.path()).unwrap();
        assert_eq!(conformance::run(&storage).await, Ok(()));
    }

    /// The provider passes the reminder suite.
    #[tokio::test]
    async fn passes_the_reminder_suite() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FjallStorage::open(dir.path()).unwrap();
        assert_eq!(reminder::conformance::run(&storage).await, Ok(()));
    }

    /// A record written before the store closed is read back, with its version, after it
    /// opens again.
    #[tokio::test]
    async fn records_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let id = GrainId::new(GrainTypeId(7), "alice");
        let etag = {
            let storage = FjallStorage::open(dir.path()).unwrap();
            storage
                .write(&id, b"42".to_vec(), None, Epoch(3))
                .await
                .unwrap()
        };

        let storage = FjallStorage::open(dir.path()).unwrap();
        let stored = storage.read(&id).await.unwrap().unwrap();
        assert_eq!((stored.data.as_slice(), stored.etag), (&b"42"[..], etag));
        assert!(storage.single_node_only());
    }
}
