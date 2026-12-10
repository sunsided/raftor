// SPDX-FileCopyrightText: Databend Labs and openraft contributors
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Ported from openraft v0.10.2, examples/log-fjall/src/lib.rs
// (https://github.com/databendlabs/openraft), adding the committed log id.

//! fjall-backed Raft log storage for openraft.
//!
//! [`FjallLogStore`] keeps Raft log entries in the `logs` keyspace of a [`fjall::Database`],
//! keyed by the big-endian log index, and the vote, the committed log id and the last purged
//! log id in the `meta` keyspace. [`SnapshotStore`] keeps a state machine's last snapshot in
//! the `snapshot` keyspace of the same database.
//! [`SnapshotKeeper`] holds an in-memory state machine's latest snapshot and saves it there.
//!
//! One database can hold the logs of many Raft groups ([`FjallLogStore::group`]): each
//! group's keys then start with its 8-byte id, so the groups share the keyspaces and the
//! journal, and every scan stays within one group. A database holds either one store made
//! with [`FjallLogStore::new`] or any number made with [`FjallLogStore::group`], never both:
//! an ungrouped store's scans would see the groups' keys.
//!
//! Every stored value is one [`FORMAT_VERSION`] byte followed by its postcard encoding
//! (ADR 0008). The byte makes a value in another encoding, such as JSON from an earlier
//! build, or a corrupt value, fail with `InvalidData` instead of decoding into the wrong data.

#![forbid(unsafe_code)]
#![deny(unused_crate_dependencies)]
#![deny(unused_qualifications)]

mod flusher;
mod keeper;
mod snapshot;
#[cfg(test)]
mod test;

use std::fmt::Debug;
use std::io;
use std::marker::PhantomData;
use std::ops::Bound;
use std::ops::RangeBounds;
use std::path::Path;

use crate::flusher::Flusher;
pub use crate::keeper::SnapshotKeeper;
pub use crate::keeper::decode_snapshot;
pub use crate::keeper::encode_snapshot;
pub use crate::snapshot::SnapshotStore;
use fjall::Database;
use fjall::Keyspace;
use fjall::KeyspaceCreateOptions;
use fjall::OwnedWriteBatch;
use fjall::PersistMode;
use fjall::Readable;
use meta::StoreMeta;
use openraft::LogState;
use openraft::OptionalSend;
use openraft::RaftLogReader;
use openraft::RaftTypeConfig;
use openraft::alias::EntryOf;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::RaftLogStorage;
use openraft::type_config::TypeConfigExt;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// A [`RaftLogStorage`] backed by a fjall [`Database`].
///
/// Every clone shares the same database, so the clone returned by
/// [`RaftLogStorage::get_log_reader`] reads every entry written through the store.
#[derive(Clone)]
pub struct FjallLogStore<C>
where
    C: RaftTypeConfig,
{
    /// The database that holds both keyspaces; clones share it.
    db: Database,

    /// The vote, the committed log id and the last purged log id.
    meta: Keyspace,

    /// Log entries, keyed by [`Self::prefix`] and the big-endian log index, so that key
    /// order is index order.
    logs: Keyspace,

    /// What every key of this store starts with: empty, or the group's 8-byte big-endian id.
    prefix: Vec<u8>,

    /// Complete writes on the calling task instead of another thread; see
    /// [`FjallLogStore::inline_io`].
    inline_io: bool,

    /// Syncs appended entries on one thread shared by every clone; `None` with
    /// [`FjallLogStore::inline_io`].
    flusher: Option<Flusher<C>>,

    /// Binds the store to one type config without holding a value of it.
    _p: PhantomData<C>,
}

impl<C> FjallLogStore<C>
where
    C: RaftTypeConfig,
{
    /// Open a standalone fjall database at `db_path` and store the log in it.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the database or its keyspaces.
    pub fn open<P>(db_path: P) -> Result<Self, io::Error>
    where
        P: AsRef<Path>,
    {
        let db = Database::builder(db_path)
            .open()
            .map_err(io::Error::other)?;
        Self::new(db)
    }

    /// Store the log in the `meta` and `logs` keyspaces of `db`, creating them if absent.
    ///
    /// Other components, such as a state machine, may share `db` as long as they use other
    /// keyspaces.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the keyspaces.
    pub fn new(db: Database) -> Result<Self, io::Error> {
        Self::with_prefix(db, Vec::new())
    }

    /// Store the log of Raft group `group` in the `meta` and `logs` keyspaces of `db`, among
    /// the logs of other groups, under keys that start with the group's id.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the keyspaces.
    pub fn group(db: Database, group: u64) -> Result<Self, io::Error> {
        Self::with_prefix(db, group.to_be_bytes().to_vec())
    }

    /// Store the log under keys that start with `prefix`.
    fn with_prefix(db: Database, prefix: Vec<u8>) -> Result<Self, io::Error> {
        let meta = db
            .keyspace("meta", KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;
        let logs = db
            .keyspace("logs", KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;
        let flusher = Some(Flusher::new(db.clone()));

        Ok(Self {
            db,
            meta,
            logs,
            prefix,
            inline_io: false,
            flusher,
            _p: PhantomData,
        })
    }

    /// The store for the state machine's last snapshot, in this log's database.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create its keyspace.
    pub fn snapshots(&self) -> Result<SnapshotStore, io::Error> {
        SnapshotStore::new(self.db.clone(), &self.prefix, self.inline_io)
    }

    /// Complete every write on the calling task and flush it to the operating system without
    /// fsync, for deterministic simulation.
    ///
    /// By default, `append` syncs on the store's flusher thread and `save_vote` on the
    /// blocking pool; their completions arrive at times that depend on the host, so a
    /// simulation seed would not reproduce a run. Inline writes survive a process crash, which is what simulations
    /// inject, but not a power loss: never use this outside tests.
    #[must_use]
    pub fn inline_io(mut self) -> Self {
        self.inline_io = true;
        self.flusher = None;
        self
    }

    /// Read a store metadata, or `None` if it has never been written.
    fn get_meta<M>(&self) -> Result<Option<M::Value>, io::Error>
    where
        M: StoreMeta<C>,
    {
        let bytes = self
            .meta
            .get(self.key(M::KEY.as_bytes()))
            .map_err(io::Error::other)?;
        bytes.map(|bytes| deserialize(&bytes)).transpose()
    }

    /// Add a write of a store metadata to `batch`.
    fn put_meta<M>(&self, batch: &mut OwnedWriteBatch, value: &M::Value) -> Result<(), io::Error>
    where
        M: StoreMeta<C>,
    {
        batch.insert(&self.meta, self.key(M::KEY.as_bytes()), serialize(value)?);
        Ok(())
    }

    /// `suffix` under this store's prefix.
    fn key(&self, suffix: &[u8]) -> Vec<u8> {
        [self.prefix.as_slice(), suffix].concat()
    }

    /// The key of the log entry at `index`.
    fn log_key(&self, index: u64) -> Vec<u8> {
        self.key(&index_key(index))
    }

    /// The keys of the log entries from `start` to `end`. An open bound stops at this
    /// store's first or last possible index, so the range never leaves its prefix.
    fn log_keys(&self, start: Bound<u64>, end: Bound<u64>) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        let start = match start {
            Bound::Unbounded => Bound::Included(self.log_key(0)),
            bound => bound.map(|index| self.log_key(index)),
        };
        let end = match end {
            Bound::Unbounded => Bound::Included(self.log_key(u64::MAX)),
            bound => bound.map(|index| self.log_key(index)),
        };

        (start, end)
    }

    /// The log index of `key`, a key of this store's logs.
    fn index_of(&self, key: &[u8]) -> Result<u64, io::Error> {
        let index = key
            .strip_prefix(self.prefix.as_slice())
            .ok_or_else(|| invalid_data(format!("log key {key:?} is not this group's")))?;
        key_index(index)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage traits are async, while fjall's reads are synchronous"
)]
impl<C> RaftLogReader<C> for FjallLogStore<C>
where
    C: RaftTypeConfig,
{
    async fn try_get_log_entries<RB>(&mut self, range: RB) -> Result<Vec<C::Entry>, io::Error>
    where
        RB: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let keys = self.log_keys(range.start_bound().cloned(), range.end_bound().cloned());

        // Scan a database snapshot, so that writes made during the scan are not seen.
        let mut entries = Vec::<EntryOf<C>>::new();
        for item in self.db.snapshot().range(&self.logs, keys) {
            let (key, value) = item.into_inner().map_err(io::Error::other)?;
            let index = self.index_of(&key)?;
            let entry: EntryOf<C> = deserialize(&value)?;

            if entry.index() != index {
                return Err(invalid_data(format!(
                    "log entry {} is stored at index {}",
                    entry.log_id(),
                    index
                )));
            }

            if let Some(prev) = entries.last()
                && prev.index().checked_add(1) != Some(index)
            {
                return Err(invalid_data(format!(
                    "hole in logs: index {} follows {}",
                    index,
                    prev.index()
                )));
            }

            entries.push(entry);
        }

        Ok(entries)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
        self.get_meta::<meta::Vote>()
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's storage traits are async, while most fjall writes are synchronous"
)]
impl<C> RaftLogStorage<C> for FjallLogStore<C>
where
    C: RaftTypeConfig,
{
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
        let last_purged_log_id = self.get_meta::<meta::LastPurged>()?;

        let all = self.log_keys(Bound::Unbounded, Bound::Unbounded);
        let last_log_id = match self.logs.range(all).next_back() {
            Some(item) => {
                let value = item.value().map_err(io::Error::other)?;
                Some(deserialize::<EntryOf<C>>(&value)?.log_id())
            }
            // Either no entry was written, or every entry is purged.
            None => last_purged_log_id.clone(),
        };

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
        // The vote must be on disk before returning: commit with fsync, off the async runtime.
        let mut batch = self.db.batch().durability(Some(PersistMode::SyncAll));
        if self.inline_io {
            batch = self.db.batch().durability(Some(PersistMode::Buffer));
        }
        self.put_meta::<meta::Vote>(&mut batch, vote)?;
        if self.inline_io {
            return batch.commit().map_err(io::Error::other);
        }

        C::spawn_blocking(move || batch.commit())
            .await?
            .map_err(io::Error::other)
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        // Not synced: losing the committed log id in a crash only makes Openraft re-apply
        // entries from an earlier point, and the next `append()` or `save_vote()` syncs it.
        let mut batch = self.db.batch();
        self.put_meta::<meta::Committed>(&mut batch, &committed)?;
        batch.commit().map_err(io::Error::other)
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
        Ok(self.get_meta::<meta::Committed>()?.flatten())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<C>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut batch = self.db.batch();
        for entry in entries {
            batch.insert(&self.logs, self.log_key(entry.index()), serialize(&entry)?);
        }

        // Commit before returning: the entries must be readable when this method returns.
        batch.commit().map_err(io::Error::other)?;
        match &self.flusher {
            // Make the entries durable on the flusher thread and report the result through
            // `callback`. All keyspaces of a database share one journal, and syncing it also
            // persists every earlier write, such as a preceding truncation.
            Some(flusher) => flusher.flush(callback),
            None => callback.io_completed(
                self.db
                    .persist(PersistMode::Buffer)
                    .map_err(io::Error::other),
            ),
        }

        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) -> Result<(), io::Error> {
        tracing::debug!("truncate_after: ({:?}, +oo)", last_log_id);

        // No entry can follow the largest possible index, so there is nothing to remove.
        let Some(start) = last_log_id.map_or(Some(0), |log_id| log_id.index().checked_add(1))
        else {
            return Ok(());
        };

        // fjall has no range delete, so every removed entry needs its own tombstone. Write them in
        // one atomic batch: removing entries one by one from `start` would leave a hole in the
        // logs if the process crashed halfway.
        let mut batch = self.db.batch();
        for item in self
            .logs
            .range(self.log_keys(Bound::Included(start), Bound::Unbounded))
        {
            batch.remove(&self.logs, item.key().map_err(io::Error::other)?);
        }
        batch.commit().map_err(io::Error::other)?;

        // Truncating does not need to be persisted: a crash may bring the removed entries back,
        // and Openraft truncates them again. The next `append()` syncs the journal, which
        // persists the truncation before the entries that replace them.
        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
        tracing::debug!("purge: [0, {:?}]", log_id);

        // Every entry up to the previous purge point is removed already. Start after it, so that
        // the scan does not walk the tombstones left by earlier purges.
        // `None` when the previous purge reached the largest possible index.
        let start = self
            .get_meta::<meta::LastPurged>()?
            .map_or(Some(0), |purged| purged.index().checked_add(1));
        let end = log_id.index();

        // Record the purge point and remove the entries in one atomic batch.
        let mut batch = self.db.batch();
        self.put_meta::<meta::LastPurged>(&mut batch, &log_id)?;
        if let Some(start) = start
            && start <= end
        {
            let keys = self.log_keys(Bound::Included(start), Bound::Included(end));
            for item in self.logs.range(keys) {
                batch.remove(&self.logs, item.key().map_err(io::Error::other)?);
            }
        }
        batch.commit().map_err(io::Error::other)?;

        // Purging does not need to be persisted: a crash that loses the batch brings back the
        // entries together with the previous purge point, and Openraft purges them again later.
        Ok(())
    }
}

/// Metadata of a raft-store.
///
/// In raft, except logs and state machine, the store also has to store several piece of metadata.
/// This sub mod defines the key-value pairs of these metadata.
mod meta {
    use openraft::RaftTypeConfig;
    use openraft::alias::LogIdOf;
    use openraft::alias::VoteOf;

    /// Defines metadata key and value
    pub(crate) trait StoreMeta<C>
    where
        C: RaftTypeConfig,
    {
        /// The key used to store in the `meta` keyspace, after the store's prefix.
        const KEY: &'static str;

        /// The type of the value to store
        type Value: serde::Serialize + serde::de::DeserializeOwned;
    }

    /// The id of the last purged log entry.
    pub(crate) struct LastPurged {}
    /// The latest vote this node cast or saw.
    pub(crate) struct Vote {}
    /// The id of the last committed log entry, if known.
    pub(crate) struct Committed {}

    impl<C> StoreMeta<C> for LastPurged
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "last_purged_log_id";
        type Value = LogIdOf<C>;
    }
    impl<C> StoreMeta<C> for Vote
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "vote";
        type Value = VoteOf<C>;
    }
    impl<C> StoreMeta<C> for Committed
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "committed";
        type Value = Option<LogIdOf<C>>;
    }
}

/// The first byte of every stored value: the version of the encoding that follows it.
///
/// Version 1 is postcard. If the encoding of a stored value ever changes: raise this, keep a
/// decoder for every older version that a deployed node may have written, and amend ADR 0008.
/// Today only version 1 decodes.
pub const FORMAT_VERSION: u8 = 1;

/// Encode a log index as a key: big-endian, so that the key order is the index order.
fn index_key(index: u64) -> [u8; 8] {
    index.to_be_bytes()
}

/// Decode the log index from a key written by [`index_key`].
fn key_index(key: &[u8]) -> Result<u64, io::Error> {
    let bytes = key
        .try_into()
        .map_err(|_| invalid_data(format!("invalid log key: {key:?}")))?;
    Ok(u64::from_be_bytes(bytes))
}

/// Encode `value` for storage: [`FORMAT_VERSION`], then its postcard encoding.
fn serialize<T>(value: &T) -> Result<Vec<u8>, io::Error>
where
    T: Serialize,
{
    postcard::to_extend(value, vec![FORMAT_VERSION])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Decode a value written by [`serialize`].
///
/// Fails with `InvalidData` if the value is empty, if its version is not [`FORMAT_VERSION`],
/// if the body is not a valid postcard value, or if bytes follow that value.
fn deserialize<T>(bytes: &[u8]) -> Result<T, io::Error>
where
    T: DeserializeOwned,
{
    let Some((&version, body)) = bytes.split_first() else {
        return Err(invalid_data("empty stored value".to_owned()));
    };
    if version != FORMAT_VERSION {
        return Err(invalid_data(format!(
            "stored value has format version {version}, expected {FORMAT_VERSION}"
        )));
    }

    let (value, rest) = postcard::take_from_bytes(body)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if !rest.is_empty() {
        return Err(invalid_data(format!(
            "{} unexpected bytes after the postcard value of a stored value",
            rest.len()
        )));
    }

    Ok(value)
}

/// An [`io::Error`] for stored data that does not decode or breaks an invariant.
fn invalid_data(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
