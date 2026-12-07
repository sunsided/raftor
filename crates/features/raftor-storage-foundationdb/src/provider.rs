//! [`FoundationDbStorage`]: one key per grain, one transaction per operation.

use std::sync::Arc;

use foundationdb::Database;
use foundationdb::FdbBindingError;
use foundationdb::MaybeCommitted;
use raftor_domain::BoxFuture;
use raftor_domain::GrainId;
use raftor_domain::storage::Epoch;
use raftor_domain::storage::Etag;
use raftor_domain::storage::GrainStorage;
use raftor_domain::storage::StorageError;
use raftor_domain::storage::Stored;
use raftor_domain::storage::check_write;

/// The bytes before a record's data: its Epoch and version, each a big-endian `u64`.
const HEADER: usize = 16;

/// The largest value FoundationDB stores, in bytes.
const VALUE_LIMIT: usize = 100_000;

/// A [`GrainStorage`] backed by FoundationDB, one key per grain under a prefix.
///
/// A key is the prefix, the grain type id as four big-endian bytes, then the Grain Key's
/// canonical bytes; its value is the record's Epoch and version, then its data. A record
/// holds at most 99,984 bytes of data, FoundationDB's value limit less the header; a
/// larger write fails with [`StorageError::Unavailable`].
pub struct FoundationDbStorage {
    /// The database, on a client network started with `foundationdb::boot`.
    db: Arc<Database>,
    /// The bytes every key of this provider starts with.
    prefix: Vec<u8>,
}

impl FoundationDbStorage {
    /// A provider over `db`, keeping its keys under `prefix`.
    ///
    /// The process must have started the client network (`foundationdb::boot`, an
    /// `unsafe fn` to call once per process) and keep it running while it uses `db`. Set a
    /// transaction timeout on `db`: by default the client retries forever while it cannot
    /// reach the cluster.
    #[must_use]
    pub fn new(db: Database, prefix: &[u8]) -> Self {
        Self {
            db: Arc::new(db),
            prefix: prefix.to_vec(),
        }
    }

    /// The key of `id`'s record.
    fn key(&self, id: &GrainId) -> Vec<u8> {
        let mut key = self.prefix.clone();
        key.extend_from_slice(&id.type_id.0.to_be_bytes());
        key.extend_from_slice(id.key.as_bytes());
        key
    }

    /// The record of `id`, if any.
    async fn get(&self, id: &GrainId) -> Result<Option<Stored>, StorageError> {
        let key = self.key(id);
        let value = self
            .db
            .run(|trx, _| {
                let key = &key;
                async move { Ok(trx.get(key, false).await?) }
            })
            .await
            .map_err(|error| unavailable(&error))?;

        value.map(|value| decode(&value)).transpose()
    }

    /// Store `data` for `id` if the conditional write rule allows it.
    async fn put(
        &self,
        id: &GrainId,
        data: &[u8],
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> Result<Etag, StorageError> {
        if data.len() > VALUE_LIMIT.saturating_sub(HEADER) {
            return Err(StorageError::Unavailable(format!(
                "a record of {} bytes exceeds FoundationDB's value limit",
                data.len()
            )));
        }

        let key = self.key(id);
        self.db
            .run(|trx, maybe_committed| {
                let key = &key;
                async move {
                    let stored = match trx.get(key, false).await? {
                        Some(value) => match decode(&value) {
                            Ok(stored) => Some(stored),
                            Err(error) => return Ok(Err(error)),
                        },
                        None => None,
                    };

                    let etag = stored.as_ref().map(|stored| stored.etag);
                    match check_write(etag, expected, epoch) {
                        Ok(next) => {
                            trx.set(key, &encode(next, data));
                            Ok(Ok(next))
                        }
                        Err(conflict) => {
                            Ok(
                                ours(maybe_committed, stored.as_ref(), expected, epoch, data)
                                    .ok_or(conflict),
                            )
                        }
                    }
                }
            })
            .await
            .map_err(|error| unavailable(&error))?
    }

    /// Delete the record of `id` if its version is `expected`.
    async fn remove(&self, id: &GrainId, expected: Etag) -> Result<(), StorageError> {
        let key = self.key(id);
        self.db
            .run(|trx, maybe_committed| {
                let key = &key;
                async move {
                    let stored = match trx.get(key, false).await? {
                        Some(value) => match decode(&value) {
                            Ok(stored) => Some(stored.etag),
                            Err(error) => return Ok(Err(error)),
                        },
                        None => None,
                    };

                    if stored == Some(expected) {
                        trx.clear(key);
                        return Ok(Ok(()));
                    }
                    // A retry after a commit that may have succeeded finds the record gone,
                    // but a newer owner's write and clear in between look the same: the
                    // outcome is unknown, so it is not reported as this clear's success.
                    if stored.is_none() && bool::from(maybe_committed) {
                        return Ok(Err(StorageError::Unavailable(
                            "the clear may or may not have committed".to_owned(),
                        )));
                    }

                    Ok(Err(StorageError::Conflict { stored }))
                }
            })
            .await
            .map_err(|error| unavailable(&error))?
    }
}

impl GrainStorage for FoundationDbStorage {
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        Box::pin(self.get(id))
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move { self.put(id, &data, expected, epoch).await })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(self.remove(id, expected))
    }
}

/// On a retry after a commit that may have succeeded, the version this write would have
/// written, if `stored` is exactly that with `data`: the earlier attempt committed. Only
/// the writer that expected `expected` produces that version under `epoch`.
fn ours(
    maybe_committed: MaybeCommitted,
    stored: Option<&Stored>,
    expected: Option<Etag>,
    epoch: Epoch,
    data: &[u8],
) -> Option<Etag> {
    let would = check_write(expected, expected, epoch).ok()?;
    let committed = bool::from(maybe_committed)
        && stored.is_some_and(|stored| stored.etag == would && stored.data == data);

    committed.then_some(would)
}

/// The value that stores `data` under `etag`.
fn encode(etag: Etag, data: &[u8]) -> Vec<u8> {
    let mut value = Vec::with_capacity(HEADER.saturating_add(data.len()));
    value.extend_from_slice(&etag.epoch.0.to_be_bytes());
    value.extend_from_slice(&etag.version.to_be_bytes());
    value.extend_from_slice(data);
    value
}

/// The record in `value`, as [`encode`] wrote it.
///
/// # Errors
///
/// [`StorageError::Unavailable`] for a value shorter than its header.
fn decode(value: &[u8]) -> Result<Stored, StorageError> {
    let missing = || StorageError::Unavailable("a record without its version".to_owned());
    let (epoch, rest) = value.split_first_chunk().ok_or_else(missing)?;
    let (version, data) = rest.split_first_chunk().ok_or_else(missing)?;

    Ok(Stored {
        data: data.to_vec(),
        etag: Etag {
            epoch: Epoch(u64::from_be_bytes(*epoch)),
            version: u64::from_be_bytes(*version),
        },
    })
}

/// A failed transaction as [`StorageError::Unavailable`].
fn unavailable(error: &FdbBindingError) -> StorageError {
    StorageError::Unavailable(error.to_string())
}

#[cfg(test)]
mod tests {
    //! The provider against a real FoundationDB. Set `FDB_CLUSTER_FILE` to the cluster
    //! file of an empty database and run the ignored tests with `--cfg raftor_fdb`;
    //! `task test:foundationdb` starts one in a container.

    use foundationdb::Database;
    use foundationdb::options::DatabaseOption;
    use raftor_domain::storage::conformance;

    use super::FoundationDbStorage;
    use super::decode;
    use super::encode;

    /// A record survives its encoding, and a value without a header is refused.
    #[test]
    fn records_round_trip() {
        let etag = raftor_domain::storage::Etag {
            epoch: raftor_domain::storage::Epoch(7),
            version: 3,
        };
        let stored = decode(&encode(etag, b"state")).unwrap();
        assert_eq!((stored.etag, stored.data.as_slice()), (etag, &b"state"[..]));
        assert!(decode(b"short").is_err(), "a value without a header");
    }

    /// The provider passes the conformance suite (E7 AC-3).
    #[test]
    #[ignore = "needs FoundationDB: task test:foundationdb"]
    fn passes_the_conformance_suite() {
        #[expect(
            unsafe_code,
            reason = "the FoundationDB client network starts through an unsafe fn (issue #129)"
        )]
        // SAFETY: `boot` runs once in this test binary, the only test that uses the client,
        // and its guard is dropped below, before the process exits.
        let network = unsafe { foundationdb::boot() };

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let outcome = runtime.block_on(async {
            let db = Database::new(None).unwrap();
            db.set_option(DatabaseOption::TransactionTimeout(10_000))
                .unwrap();
            let storage = FoundationDbStorage::new(db, b"raftor-conformance/");
            conformance::run(&storage).await
        });
        drop(runtime);
        drop(network);

        assert_eq!(outcome, Ok(()));
    }
}
