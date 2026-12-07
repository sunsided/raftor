//! Grain State storage providers (ADR 0007).
//!
//! [`FjallStorage`] keeps each grain's record in a fjall database on the node's disk. It
//! suits a single node: the runtime refuses it in a cluster of more than one node, since a
//! Shard that moves would leave its state behind.

#![forbid(unsafe_code)]

/// The fjall version this crate uses, for a caller that passes its own
/// [`Database`](fjall::Database) to [`FjallStorage::new`].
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
use raftor_domain::storage::Epoch;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;
use raftor_domain::storage::check_write;

/// The keyspace that holds the records.
const KEYSPACE: &str = "grains";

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

    /// Keep the records in the `grains` keyspace of `db`, creating it if absent. Others may
    /// share `db` under other keyspaces.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the keyspace.
    pub fn new(db: Database) -> io::Result<Self> {
        let grains = db
            .keyspace(KEYSPACE, KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;

        Ok(Self {
            db,
            grains,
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
    use raftor_domain::storage::Epoch;
    use raftor_domain::storage::GrainStorage as _;
    use raftor_domain::storage::conformance;

    use super::FjallStorage;

    /// The provider passes the conformance suite (E7 AC-1).
    #[tokio::test]
    async fn passes_the_conformance_suite() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FjallStorage::open(dir.path()).unwrap();
        assert_eq!(conformance::run(&storage).await, Ok(()));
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
