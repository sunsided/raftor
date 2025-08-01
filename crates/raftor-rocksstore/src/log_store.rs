//! Provides `RocksLogStore`, a persistent implementation of `RaftLogStorage` using RocksDB.
//!
//! This module implements a durable log storage for the Raft consensus protocol using RocksDB
//! as the underlying storage engine. It stores log entries and metadata in separate column families
//! and ensures durability through explicit WAL (Write-Ahead Log) flushing.
//!
//! ## Architecture Overview
//!
//! The RocksDB implementation uses three column families:
//! - `meta`: Stores metadata like votes and last purged log ID as JSON-serialized values
//! - `logs`: Stores log entries as JSON-serialized values with binary-encoded log indices as keys
//! - `sm_meta`: Used by the state machine for snapshot storage (managed in state_machine.rs)
//!
//! ## Key Features
//!
//! The implementation supports all required operations for a Raft log store including:
//! - Appending new log entries with immediate in-memory availability and async disk persistence
//! - Truncating logs (removing entries after a specific index) using RocksDB range deletion
//! - Purging logs (removing entries up to a specific index) with metadata tracking
//! - Managing votes and other metadata with atomic updates
//!
//! Unlike the in-memory implementation, this storage persists across process restarts
//! and is suitable for production use.
//!
//! ## Developer Guide
//!
//! ### Performance Considerations
//!
//! - **Key encoding**: Log indices are encoded as big-endian u64 for efficient range operations
//! - **Batch operations**: Use RocksDB's range deletion for efficient truncate/purge operations
//! - **WAL flushing**: Explicit WAL flushes ensure durability but may impact performance
//! - **JSON serialization**: Simple but not the most efficient; consider binary formats for high throughput
//!
//! ### Customization Points
//!
//! To adapt this implementation:
//!
//! 1. **Serialization format**: Replace JSON with more efficient formats like bincode or protobuf
//! 2. **Column family configuration**: Tune RocksDB options for your workload in the `new` function in `lib.rs`
//! 3. **Error handling**: Customize error mapping in the `StoreMeta` trait implementations
//! 4. **Metadata storage**: Add new metadata types by implementing the `StoreMeta` trait
//!
//! ### Extension Points
//!
//! - **Compression**: Enable RocksDB compression for log entries to save disk space
//! - **Backup/restore**: Add methods to backup and restore the log store
//! - **Metrics**: Add instrumentation for monitoring log operations
//! - **Async I/O**: Consider using async RocksDB operations for better concurrency
//!
//! ### Thread Safety
//!
//! The implementation is thread-safe through RocksDB's internal synchronization and the use of
//! `Arc<DB>`. Multiple `RocksLogStore` instances can safely share the same database instance.

use std::error::Error;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::ops::RangeBounds;
use std::sync::Arc;

use byteorder::BigEndian;
use byteorder::ReadBytesExt;
use byteorder::WriteBytesExt;
use meta::StoreMeta;
use openraft::LogState;
use openraft::OptionalSend;
use openraft::RaftLogReader;
use openraft::RaftTypeConfig;
use openraft::StorageError;
use openraft::alias::EntryOf;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use openraft::storage::RaftLogStorage;
use rocksdb::ColumnFamily;
use rocksdb::DB;
use rocksdb::Direction;

#[derive(Debug, Clone)]
/// A RocksDB-backed implementation of the Raft log storage.
///
/// This struct provides persistent storage for Raft log entries and metadata using RocksDB.
/// It implements both the `RaftLogStorage` and `RaftLogReader` traits from openraft.
///
/// The implementation uses separate column families in RocksDB to store different types of data:
/// - "meta": Stores metadata like votes and last purged log ID
/// - "logs": Stores the actual log entries with binary-encoded log indices as keys
///
/// The struct is designed to be cloneable and thread-safe, using an Arc-wrapped RocksDB instance.
pub struct RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    /// Shared reference to the RocksDB instance
    db: Arc<DB>,
    /// PhantomData to track the RaftTypeConfig generic parameter
    _p: PhantomData<C>,
}

impl<C> RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    /// Creates a new RocksLogStore instance with the provided RocksDB database.
    ///
    /// This constructor verifies that the required column families ("meta" and "logs") exist
    /// in the provided database. These column families should have been created when the
    /// database was initialized.
    ///
    /// # Parameters
    /// - `db`: An Arc-wrapped RocksDB instance with the required column families
    ///
    /// # Panics
    /// - If the "meta" or "logs" column families are not found in the database
    ///
    /// # Implementation Details
    /// The constructor checks for the required column families and initializes the store
    /// with the provided database. The PhantomData is used to track the RaftTypeConfig
    /// generic parameter.
    pub fn new(db: Arc<DB>) -> Self {
        // Verify that required column families exist
        db.cf_handle("meta")
            .expect("column family `meta` not found");
        db.cf_handle("logs")
            .expect("column family `logs` not found");

        Self {
            db,
            _p: Default::default(),
        }
    }

    /// Gets a reference to the "meta" column family.
    ///
    /// This column family is used to store metadata like votes and last purged log ID.
    ///
    /// # Returns
    /// - A reference to the "meta" column family
    ///
    /// # Panics
    /// - If the "meta" column family is not found (should never happen after constructor check)
    fn cf_meta(&self) -> &ColumnFamily {
        self.db.cf_handle("meta").unwrap()
    }

    /// Gets a reference to the "logs" column family.
    ///
    /// This column family is used to store the actual log entries with binary-encoded
    /// log indices as keys.
    ///
    /// # Returns
    /// - A reference to the "logs" column family
    ///
    /// # Panics
    /// - If the "logs" column family is not found (should never happen after constructor check)
    fn cf_logs(&self) -> &ColumnFamily {
        self.db.cf_handle("logs").unwrap()
    }

    /// Retrieves a metadata value from the store.
    ///
    /// This method fetches a metadata value from the "meta" column family using the key
    /// defined by the StoreMeta trait. The value is deserialized from JSON format.
    ///
    /// # Type Parameters
    /// - `M`: A type implementing StoreMeta that defines the key and value type
    ///
    /// # Returns
    /// - `Ok(Some(value))`: If the metadata exists and was successfully retrieved
    /// - `Ok(None)`: If the metadata does not exist
    /// - `Err`: If there was an error reading or deserializing the metadata
    ///
    /// # Implementation Details
    /// The method first retrieves the raw bytes from RocksDB, then deserializes them
    /// using serde_json if they exist. Error handling is delegated to the StoreMeta trait.
    fn get_meta<M: StoreMeta<C>>(&self) -> Result<Option<M::Value>, StorageError<C>> {
        // Get raw bytes from RocksDB using the key defined by StoreMeta
        let bytes = self
            .db
            .get_cf(self.cf_meta(), M::KEY)
            .map_err(M::read_err)?;

        // Return None if the key doesn't exist
        let Some(bytes) = bytes else {
            return Ok(None);
        };

        // Deserialize the value from JSON
        let t = serde_json::from_slice(&bytes).map_err(M::read_err)?;

        Ok(Some(t))
    }

    /// Saves a metadata value to the store.
    ///
    /// This method serializes the provided value to JSON and stores it in the "meta"
    /// column family using the key defined by the StoreMeta trait.
    ///
    /// # Type Parameters
    /// - `M`: A type implementing StoreMeta that defines the key and value type
    ///
    /// # Parameters
    /// - `value`: The value to store
    ///
    /// # Returns
    /// - `Ok(())`: If the value was successfully stored
    /// - `Err`: If there was an error serializing or storing the value
    ///
    /// # Implementation Details
    /// The method serializes the value to JSON, then stores it in RocksDB.
    /// Error handling is delegated to the StoreMeta trait.
    fn put_meta<M: StoreMeta<C>>(&self, value: &M::Value) -> Result<(), StorageError<C>> {
        // Serialize the value to JSON
        let json_value = serde_json::to_vec(value).map_err(|e| M::write_err(value, e))?;

        // Store the serialized value in RocksDB
        self.db
            .put_cf(self.cf_meta(), M::KEY, json_value)
            .map_err(|e| M::write_err(value, e))?;

        Ok(())
    }
}

/// A trait defining the interface for a Raft log subsystem.
///
/// This interface is accessed read-only by replication sub task: `ReplicationCore`.
///
/// A log reader must also be able to read the last saved vote by [`RaftLogStorage::save_vote`],
/// See: [log-stream](`crate::docs::protocol::replication::log_stream`).
///
/// Typically, the log reader implementation as such will be hidden behind an `Arc<T>` and
/// this interface implemented on the `Arc<T>`. It can be co-implemented with [`RaftLogStorage`]
/// interface on the same cloneable object, if the underlying state machine is anyway synchronized.
///
/// [`RaftLogStorage`]: crate::storage::RaftLogStorage
/// [`RaftLogStorage::save_vote`]: crate::storage::RaftLogStorage::save_vote
///
/// # RocksDB Implementation
///
/// The RocksLogStore implements this trait by:
/// - Using the "logs" column family to store and retrieve log entries
/// - Using binary-encoded log indices as keys for efficient range queries
/// - Providing consistent read access to the log entries and vote information
/// - Supporting cloning for concurrent access by multiple replication tasks
impl<C> RaftLogReader<C> for RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    /// Get a series of log entries from storage.
    ///
    /// This method retrieves log entries within the specified range. The range is defined by
    /// any type that implements `RangeBounds<u64>`, such as `start..end` or `start..=end`.
    ///
    /// ### Correctness requirements
    ///
    /// - All log entries in the range must be returned. Unlike
    ///   [`limited_get_log_entries()`](Self::limited_get_log_entries), which may return only the
    ///   first several log entries.
    ///
    /// - If the log doesn't contain all the requested entries, return the existing entries. The
    ///   absence of an entry is tolerated only at the beginning or end of the range. Missing
    ///   entries within the range (i.e., holes) are not permitted and should result in a
    ///   `StorageError`.
    ///
    /// - The read operation must be transactional. That is, it should not reflect any state changes
    ///   that occur after the read operation has commenced.
    ///
    /// # Implementation Details
    ///
    /// This implementation uses RocksDB's iterator functionality to efficiently retrieve log entries:
    /// 1. It converts the start of the range to a binary key format using `id_to_bin`
    /// 2. It creates a forward iterator starting from that key
    /// 3. It iterates through entries, deserializing each one and checking if it's within the requested range
    /// 4. It stops iteration once it finds an entry outside the range
    ///
    /// The implementation leverages RocksDB's ordered key-value storage to efficiently retrieve
    /// entries in a specific range without having to scan the entire database.
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<C>> {
        // Convert the range start bound to a binary key for RocksDB
        let start = match range.start_bound() {
            std::ops::Bound::Included(x) => id_to_bin(*x),
            std::ops::Bound::Excluded(x) => id_to_bin(*x + 1),
            std::ops::Bound::Unbounded => id_to_bin(0),
        };

        let mut res = Vec::new();

        // Create a forward iterator starting from the calculated key
        let it = self.db.iterator_cf(
            self.cf_logs(),
            rocksdb::IteratorMode::From(&start, Direction::Forward),
        );

        // Iterate through entries in the range
        for item_res in it {
            // Get the key-value pair, handling any RocksDB errors
            let (id, val) = item_res.map_err(read_logs_err)?;

            // Convert the binary key back to a log index
            let id = bin_to_id(&id);

            // Stop if we've gone past the requested range
            if !range.contains(&id) {
                break;
            }

            // Deserialize the log entry from JSON
            let entry: EntryOf<C> = serde_json::from_slice(&val).map_err(read_logs_err)?;

            // Verify that the entry's index matches the key (consistency check)
            assert_eq!(id, entry.index());

            // Add the entry to the result vector
            res.push(entry);
        }
        Ok(res)
    }

    /// Return the last saved vote by [`RaftLogStorage::save_vote`].
    ///
    /// A log reader must also be able to read the last saved vote by [`RaftLogStorage::save_vote`],
    /// See: [log-stream](`crate::docs::protocol::replication::log_stream`)
    ///
    /// [`RaftLogStorage::save_vote`]: crate::storage::RaftLogStorage::save_vote
    ///
    /// # Implementation Details
    ///
    /// This implementation retrieves the vote from the "meta" column family using the key defined
    /// by the `meta::Vote` type. It leverages the generic `get_meta` method which handles:
    /// - Reading the raw bytes from RocksDB
    /// - Deserializing the JSON-encoded vote data
    /// - Proper error handling through the StoreMeta trait
    ///
    /// The vote is stored as a single key-value pair in the metadata column family, making
    /// retrieval efficient and atomic.
    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, StorageError<C>> {
        self.get_meta::<meta::Vote>()
    }
}

/// API for log store.
///
/// `vote` API are also included because in raft, vote is part to the log: `vote` is about **when**,
/// while `log` is about **what**. A distributed consensus is about **at what a time, happened what
/// a event**.
///
/// ### To ensure correctness:
///
/// - Logs must be consecutive, i.e., there must **NOT** leave a **hole** in logs.
/// - All write-IO must be serialized, i.e., the internal implementation must **NOT** apply a latter
///   write request before a former write request is completed. This rule applies to both `vote` and
///   `log` IO. E.g., Saving a vote and appending a log entry must be serialized too.
///
/// # RocksDB Implementation
///
/// The RocksLogStore implements this trait by:
/// - Using RocksDB's column families to separate metadata and log entries
/// - Ensuring durability through explicit WAL (Write-Ahead Log) flushing
/// - Leveraging RocksDB's range operations for efficient log truncation and purging
/// - Maintaining atomic updates for critical metadata like votes
/// - Serializing operations through RocksDB's internal concurrency control
impl<C> RaftLogStorage<C> for RocksLogStore<C>
where
    C: RaftTypeConfig,
{
    /// Log reader type.
    ///
    /// Log reader is used by multiple replication tasks, which read logs and send them to remote
    /// nodes.
    type LogReader = Self;

    /// Returns the last deleted log id and the last log id.
    ///
    /// The impl should **not** consider the applied log id in state machine.
    /// The returned `last_log_id` could be the log id of the last present log entry, or the
    /// `last_purged_log_id` if there is no entry at all.
    ///
    /// # Implementation Details
    ///
    /// This implementation determines the log state by:
    /// 1. Finding the last log entry by creating a reverse iterator from the end of the "logs" column family
    /// 2. Deserializing the entry (if found) to extract its log ID
    /// 3. Retrieving the last purged log ID from the metadata store
    /// 4. Handling the case where no logs exist by using the last purged log ID as the last log ID
    ///
    /// The method leverages RocksDB's ability to efficiently seek to the end of a sorted key range,
    /// making it a constant-time operation regardless of the number of log entries.
    async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<C>> {
        // Get the last log entry by creating a reverse iterator from the end
        let last = self
            .db
            .iterator_cf(self.cf_logs(), rocksdb::IteratorMode::End)
            .next();

        // Extract the log ID from the last entry if it exists
        let last_log_id = match last {
            None => None,
            Some(res) => {
                let (_log_index, entry_bytes) = res.map_err(read_logs_err)?;
                let ent =
                    serde_json::from_slice::<EntryOf<C>>(&entry_bytes).map_err(read_logs_err)?;
                Some(ent.log_id())
            }
        };

        // Get the last purged log ID from metadata
        let last_purged_log_id = self.get_meta::<meta::LastPurged>()?;

        // If there are no logs, use the last purged log ID as the last log ID
        let last_log_id = match last_log_id {
            None => last_purged_log_id.clone(),
            Some(x) => Some(x),
        };

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    /// Get the log reader.
    ///
    /// The method is intentionally async to give the implementation a chance to use asynchronous
    /// primitives to serialize access to the common internal object, if needed.
    ///
    /// # Implementation Details
    ///
    /// This implementation simply returns a clone of the RocksLogStore itself, since it implements
    /// both RaftLogStorage and RaftLogReader traits. The cloning is efficient because:
    ///
    /// 1. The RocksDB instance is wrapped in an Arc, so only the reference count is incremented
    /// 2. The PhantomData marker has zero size
    ///
    /// This approach allows multiple readers to access the log store concurrently without
    /// blocking each other, while still maintaining consistency through RocksDB's internal
    /// concurrency control.
    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    /// Save vote to storage.
    ///
    /// ### To ensure correctness:
    ///
    /// The vote must be persisted on disk before returning.
    ///
    /// # Implementation Details
    ///
    /// This implementation retrieves the vote from the "meta" column family using the key defined
    /// by the `meta::Vote` type. It leverages the generic `put_meta` method which handles:
    /// - Serializing the vote data to JSON
    /// - Writing it to RocksDB with the appropriate key
    /// - Proper error handling through the StoreMeta trait
    ///
    /// After writing the vote, it explicitly flushes the Write-Ahead Log (WAL) to ensure
    /// durability before returning, as required by the Raft protocol for vote persistence.
    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), StorageError<C>> {
        // Store the vote in the metadata column family
        self.put_meta::<meta::Vote>(vote)?;

        // Ensure the vote is persisted to disk by flushing the WAL
        self.db
            .flush_wal(true)
            .map_err(|e| StorageError::write_vote(&e))?;
        Ok(())
    }

    /// Saves the last committed log id to storage.
    ///
    /// # Optional feature
    ///
    /// If the state machine flushes state to disk before
    /// returning from `apply()`, then the application does not need to implement this method.
    /// Otherwise, this method is also optional(but not recommended), but your application has to
    /// deal with state reversion of state machine carefully upon restart. E.g., do not serve
    /// read operation a new `commit` message is received.
    ///
    /// See: [`docs::data::log_pointers`].
    ///
    /// [`docs::data::log_pointers`]: `crate::docs::data::log_pointers#optionally-persisted-committed`
    ///
    /// # Implementation Details
    ///
    /// This implementation persists the committed log ID to RocksDB by:
    /// 1. Using the generic `put_meta` method with the `Committed` metadata type
    /// 2. Serializing the log ID to JSON and storing it in the "meta" column family
    /// 3. Using the key "committed_log_id" for consistent retrieval
    /// 4. Handling the case where committed is None by storing the None value
    /// 5. Flushing the Write-Ahead Log to ensure durability
    ///
    /// This ensures that the committed log ID survives restarts and can be used to
    /// track which entries have been safely committed to the cluster.
    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<C>>,
    ) -> Result<(), StorageError<C>> {
        // Store the committed log ID in the metadata column family if it exists
        if let Some(log_id) = committed {
            self.put_meta::<meta::Committed>(&log_id)?;
        }

        // Ensure the committed log ID is persisted to disk by flushing the WAL
        self.db
            .flush_wal(true)
            .map_err(|e| StorageError::write(&e))?;
        Ok(())
    }

    /// Return the last saved committed log id by [`Self::save_committed`].
    ///
    /// # Implementation Details
    ///
    /// This implementation retrieves the committed log ID from RocksDB by:
    /// 1. Using the generic `get_meta` method with the `Committed` metadata type
    /// 2. Reading from the "meta" column family using the key "committed_log_id"
    /// 3. Deserializing the JSON-stored log ID back to the LogId type
    /// 4. Returning None if no committed log ID has been stored yet
    /// 5. Proper error handling through the StoreMeta trait
    ///
    /// This allows the Raft implementation to recover the last committed log ID
    /// after a restart, enabling proper state machine synchronization.
    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, StorageError<C>> {
        // Retrieve the committed log ID from the metadata column family
        self.get_meta::<meta::Committed>()
    }

    /// Append log entries and call the `callback` once logs are persisted on disk.
    ///
    /// It should returns immediately after saving the input log entries in memory, and calls the
    /// `callback` when the entries are persisted on disk, i.e., avoid blocking.
    ///
    /// This method is still async because preparing the IO is usually async.
    ///
    /// ### To ensure correctness:
    ///
    /// - When this method returns, the entries must be readable, i.e., a `LogReader` can read these
    ///   entries.
    ///
    /// - When the `callback` is called, the entries must be persisted on disk.
    ///
    ///   NOTE that: the `callback` can be called either before or after this method returns.
    ///
    /// - There must not be a **hole** in logs. Because Raft only examine the last log id to ensure
    ///   correctness.
    ///
    /// # Implementation Details
    ///
    /// This implementation appends log entries to RocksDB by:
    /// 1. Iterating through each entry and storing it individually in the "logs" column family
    /// 2. Converting each log index to a binary key format using `id_to_bin` for efficient storage and retrieval
    /// 3. Serializing each entry to JSON before storing it
    /// 4. Explicitly flushing the Write-Ahead Log (WAL) to ensure durability before notifying the callback
    /// 5. Calling the callback with a success result once all entries are persisted
    ///
    /// The implementation ensures that entries are immediately readable after being written to RocksDB's
    /// memory tables, and durable after the WAL flush completes. This satisfies the Raft requirement
    /// that entries must be readable when the method returns and persisted when the callback is called.
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), StorageError<C>>
    where
        I: IntoIterator<Item = EntryOf<C>> + Send,
    {
        // Iterate through each entry and store it in RocksDB
        for entry in entries {
            // Convert the log index to a binary key format
            let id = id_to_bin(entry.index());
            // Verify the conversion is correct (sanity check)
            assert_eq!(bin_to_id(&id), entry.index());

            // Store the entry in the "logs" column family with the binary key
            // The entry is serialized to JSON before storage
            self.db
                .put_cf(
                    self.cf_logs(),
                    id,
                    serde_json::to_vec(&entry).map_err(|e| StorageError::write_logs(&e))?,
                )
                .map_err(|e| StorageError::write_logs(&e))?;
        }

        // Ensure durability by flushing the Write-Ahead Log
        // This guarantees that entries are persisted to disk before the callback is called
        self.db
            .flush_wal(true)
            .map_err(|e| StorageError::write_logs(&e))?;

        // Notify the callback that IO has completed successfully
        // If there is an error earlier, the callback will be dropped
        callback.io_completed(Ok(()));
        Ok(())
    }

    /// Truncate logs since `log_id`, inclusive
    ///
    /// ### To ensure correctness:
    ///
    /// - It must not leave a **hole** in logs.
    ///
    /// # Implementation Details
    ///
    /// This implementation removes all log entries from the specified log_id onwards by:
    /// 1. Converting the log_id index to a binary key format for the range start
    /// 2. Using the maximum possible u64 value as the range end to ensure all subsequent entries are deleted
    /// 3. Leveraging RocksDB's `delete_range_cf` for efficient bulk deletion of the key range
    /// 4. Flushing the Write-Ahead Log to ensure the deletions are persisted to disk
    ///
    /// The range deletion is atomic and efficient, avoiding the need to iterate through
    /// individual entries. This maintains log consistency by ensuring no gaps are left
    /// in the remaining log sequence.
    async fn truncate(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
        tracing::debug!("truncate: [{:?}, +oo)", log_id);

        let from = id_to_bin(log_id.index());
        let to = id_to_bin(0xff_ff_ff_ff_ff_ff_ff_ff);
        self.db
            .delete_range_cf(self.cf_logs(), &from, &to)
            .map_err(|e| StorageError::write_logs(&e))?;

        self.db
            .flush_wal(true)
            .map_err(|e| StorageError::write_logs(&e))?;
        Ok(())
    }

    /// Purge logs upto `log_id`, inclusive
    ///
    /// ### To ensure correctness:
    ///
    /// - It must not leave a **hole** in logs.
    ///
    /// # Implementation Details
    ///
    /// This implementation removes log entries from the beginning up to and including the specified log_id by:
    /// 1. First storing the purged log_id as metadata so openraft knows which logs have been removed
    /// 2. Converting the range [0, log_id.index() + 1) to binary key format for RocksDB deletion
    /// 3. Using `delete_range_cf` to efficiently remove all entries in the specified range
    /// 4. Not flushing the WAL since purging is an optimization and doesn't need immediate persistence
    ///
    /// Unlike truncate, purge removes entries from the beginning of the log and updates metadata
    /// to track the last purged log ID. This allows openraft to know that earlier entries have
    /// been removed and should be ignored during recovery. The operation is safe because openraft
    /// only purges logs that are no longer needed for consensus.
    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
        tracing::debug!("delete_log: [0, {:?}]", log_id);

        // Write the last-purged log id before purging the logs.
        // The logs at and before last-purged log id will be ignored by openraft.
        // Therefore, there is no need to do it in a transaction.
        self.put_meta::<meta::LastPurged>(&log_id)?;

        let from = id_to_bin(0);
        let to = id_to_bin(log_id.index() + 1);
        self.db
            .delete_range_cf(self.cf_logs(), &from, &to)
            .map_err(|e| StorageError::write_logs(&e))?;

        // Purging does not need to be persistent.
        Ok(())
    }
}

/// Metadata of a raft-store.
///
/// In raft, except logs and state machine, the store also has to store several piece of metadata.
/// This sub mod defines the key-value pairs of these metadata.
mod meta {
    use openraft::AnyError;
    use openraft::ErrorSubject;
    use openraft::ErrorVerb;
    use openraft::RaftTypeConfig;
    use openraft::StorageError;
    use openraft::alias::LogIdOf;
    use openraft::alias::VoteOf;

    /// Defines metadata key and value
    pub(crate) trait StoreMeta<C>
    where
        C: RaftTypeConfig,
    {
        /// The key used to store in rocksdb
        const KEY: &'static str;

        /// The type of the value to store
        type Value: serde::Serialize + serde::de::DeserializeOwned;

        /// The subject this meta belongs to, and will be embedded into the returned storage error.
        fn subject(v: Option<&Self::Value>) -> ErrorSubject<C>;

        fn read_err(e: impl std::error::Error + 'static) -> StorageError<C> {
            StorageError::new(Self::subject(None), ErrorVerb::Read, AnyError::new(&e))
        }

        fn write_err(v: &Self::Value, e: impl std::error::Error + 'static) -> StorageError<C> {
            StorageError::new(Self::subject(Some(v)), ErrorVerb::Write, AnyError::new(&e))
        }
    }

    pub(crate) struct LastPurged;
    pub(crate) struct Vote;
    pub(crate) struct Committed;

    impl<C> StoreMeta<C> for LastPurged
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "last_purged_log_id";
        type Value = LogIdOf<C>;

        fn subject(_v: Option<&Self::Value>) -> ErrorSubject<C> {
            ErrorSubject::Store
        }
    }

    impl<C> StoreMeta<C> for Vote
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "vote";
        type Value = VoteOf<C>;

        fn subject(_v: Option<&Self::Value>) -> ErrorSubject<C> {
            ErrorSubject::Vote
        }
    }

    impl<C> StoreMeta<C> for Committed
    where
        C: RaftTypeConfig,
    {
        const KEY: &'static str = "committed_log_id";
        type Value = LogIdOf<C>;

        fn subject(_v: Option<&Self::Value>) -> ErrorSubject<C> {
            ErrorSubject::Store
        }
    }
}

/// Converts an `u64` log entry index into bytes for storing in RocksDB.
///
/// The index is encoded as an 8-byte big endian number to ensure correct lexicographical sorting
/// of keys in RocksDB. This encoding allows keys to be ordered naturally when iterating the database.
/// When reading the bytes back, use [`bin_to_id`] to decode the u64 value.
///
/// # Returns
/// A Vec<u8> containing the 8-byte big endian encoded index
///
/// # Panics
/// Will panic if writing the u64 to the buffer fails, which should never happen as the buffer is
/// pre-allocated with sufficient capacity.
fn id_to_bin(id: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8);
    buf.write_u64::<BigEndian>(id).unwrap();
    buf
}

/// Converts bytes stored in RocksDB into a log entry index (`u64`).
///
/// This function reads the first 8 bytes of a buffer in big endian order and converts it to an `u64`.
/// It is used to read log entry indexes from RocksDB keys when iterating over entries in the log store.
/// The bytes are expected to be encoded with big endian to maintain the correct sort order in RocksDB.
///
/// This is the counterpart to [`id_to_bin`] which converts indexes to bytes for storage.
///
/// # Panics
///
/// Panics if the input buffer is less than 8 bytes or if the bytes cannot be read as a u64.
fn bin_to_id(buf: &[u8]) -> u64 {
    (&buf[0..8]).read_u64::<BigEndian>().unwrap()
}

fn read_logs_err<C>(e: impl Error + 'static) -> StorageError<C>
where
    C: RaftTypeConfig,
{
    StorageError::read_logs(&e)
}
