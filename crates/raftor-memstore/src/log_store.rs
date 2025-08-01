//! Provides `LogStore`, an in-memory implementation of `RaftLogStorage` for testing and examples.
//!
//! This module implements a simple, non-persistent log storage for the Raft consensus protocol using
//! Rust's standard collections. It stores log entries and metadata in memory using a BTreeMap and
//! provides thread safety through a Mutex.
//!
//! ## Architecture Overview
//!
//! The in-memory implementation uses standard Rust collections:
//! - `BTreeMap<u64, Entry>`: Stores log entries with log indices as keys for efficient range queries
//! - `Option<LogId>`: Tracks metadata like last purged log ID, committed log ID, and vote
//! - `Arc<Mutex<LogStoreInner>>`: Provides thread-safe access to the shared log store
//!
//! ## Key Features
//!
//! The implementation supports all required operations for a Raft log store including:
//! - Appending new log entries with immediate availability (no persistence delay)
//! - Truncating logs (removing entries after a specific index) using BTreeMap range operations
//! - Purging logs (removing entries up to a specific index) with metadata tracking
//! - Managing votes and other metadata with simple in-memory storage
//!
//! Unlike the RocksDB implementation, this storage does not persist across process restarts
//! and is primarily intended for testing, examples, and learning purposes.
//!
//! ## Developer Guide
//!
//! ### Performance Characteristics
//!
//! - **Memory usage**: All data is kept in memory, so memory usage grows with log size
//! - **Access patterns**: BTreeMap provides O(log n) access and efficient range operations
//! - **Concurrency**: Single Mutex protects all operations, which may limit concurrent access
//! - **No I/O overhead**: All operations are purely in-memory with no disk I/O
//!
//! ### Customization Points
//!
//! To adapt this implementation:
//!
//! 1. **Storage backend**: Replace BTreeMap with other collections for different performance characteristics
//! 2. **Concurrency model**: Use more granular locking or lock-free data structures
//! 3. **Memory management**: Add memory limits or LRU eviction for long-running processes
//! 4. **Persistence**: Add optional persistence layer for durability
//!
//! ### Extension Points
//!
//! - **Memory limits**: Add configurable memory limits with automatic log compaction
//! - **Metrics**: Add instrumentation for monitoring memory usage and operation counts
//! - **Persistence**: Add optional file-based persistence for development environments
//! - **Compression**: Add in-memory compression for large log entries
//!
//! ### Thread Safety
//!
//! The implementation is thread-safe through the use of `Arc<Mutex<LogStoreInner>>`.
//! Multiple `LogStore` instances can safely share the same underlying data, but all
//! operations are serialized through the mutex.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::RangeBounds;
use std::sync::Arc;

use openraft::LogState;
use openraft::RaftTypeConfig;
use openraft::StorageError;
use openraft::alias::LogIdOf;
use openraft::alias::VoteOf;
use openraft::entry::RaftEntry;
use openraft::storage::IOFlushed;
use tokio::sync::Mutex;

/// An in-memory implementation of the Raft log storage.
///
/// This struct provides non-persistent storage for Raft log entries and metadata using
/// standard Rust collections. It implements both the `RaftLogStorage` and `RaftLogReader`
/// traits from openraft.
///
/// The implementation uses a BTreeMap to store log entries with log indices as keys,
/// providing efficient range queries and ordered iteration. All data is kept in memory
/// and protected by a Mutex for thread safety.
///
/// The struct is designed to be cloneable and thread-safe, using an Arc-wrapped Mutex
/// around the actual storage implementation.
///
/// # Usage
///
/// This implementation is primarily intended for:
/// - Testing Raft implementations
/// - Examples and learning purposes
/// - Development environments where persistence is not required
/// - Scenarios where fast, in-memory access is preferred over durability
#[derive(Clone, Debug, Default)]
pub struct LogStore<C: RaftTypeConfig> {
    /// Shared reference to the actual log storage implementation
    inner: Arc<Mutex<LogStoreInner<C>>>,
}

/// The actual storage implementation for the in-memory log store.
///
/// This struct contains all the data structures needed to implement a Raft log store:
/// - A BTreeMap for storing log entries with efficient range operations
/// - Metadata fields for tracking Raft state (last purged, committed, vote)
///
/// All operations on this struct are synchronous and purely in-memory.
/// Thread safety is provided by the outer LogStore struct through a Mutex.
#[derive(Debug)]
pub struct LogStoreInner<C: RaftTypeConfig> {
    /// The last purged log id.
    ///
    /// This tracks the highest log ID that has been purged from storage.
    /// Entries at or before this ID are considered permanently removed.
    last_purged_log_id: Option<LogIdOf<C>>,

    /// The Raft log entries stored as a BTreeMap.
    ///
    /// Uses log index (u64) as the key for efficient range queries and ordered iteration.
    /// The BTreeMap ensures entries are always stored in index order.
    log: BTreeMap<u64, C::Entry>,

    /// The last committed log id.
    ///
    /// This tracks the highest log ID that has been committed by the Raft cluster.
    /// Committed entries are safe to apply to the state machine.
    committed: Option<LogIdOf<C>>,

    /// The current granted vote.
    ///
    /// Stores the most recent vote granted by this node, including the term
    /// and candidate information.
    vote: Option<VoteOf<C>>,
}

impl<C: RaftTypeConfig> Default for LogStoreInner<C> {
    fn default() -> Self {
        Self {
            last_purged_log_id: None,
            log: BTreeMap::new(),
            committed: None,
            vote: None,
        }
    }
}

impl<C: RaftTypeConfig> LogStoreInner<C> {
    /// Get a series of log entries from storage within the specified range.
    ///
    /// This method retrieves log entries within the specified range. The range is defined by
    /// any type that implements `RangeBounds<u64>`, such as `start..end` or `start..=end`.
    ///
    /// # Implementation Details
    ///
    /// This implementation uses BTreeMap's range functionality to efficiently retrieve log entries:
    /// 1. It uses the BTreeMap's `range()` method with the provided range bounds
    /// 2. It maps over the key-value pairs, extracting and cloning the entry values
    /// 3. It collects the results into a vector and returns them
    ///
    /// The BTreeMap's range operation is efficient (O(log n + k) where k is the number of entries)
    /// and leverages the natural ordering of log indices for fast range queries.
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug>(
        &mut self,
        range: RB,
    ) -> Result<Vec<C::Entry>, StorageError<C>>
    where
        C::Entry: Clone,
    {
        // Use BTreeMap's efficient range operation to get entries in the specified range
        let response = self
            .log
            .range(range.clone())
            .map(|(_, val)| val.clone())
            .collect::<Vec<_>>();
        Ok(response)
    }

    /// Returns the last deleted log id and the last log id.
    ///
    /// The impl should **not** consider the applied log id in state machine.
    /// The returned `last_log_id` could be the log id of the last present log entry, or the
    /// `last_purged_log_id` if there is no entry at all.
    ///
    /// # Implementation Details
    ///
    /// This implementation determines the log state by:
    /// 1. Finding the last log entry using BTreeMap's `iter().next_back()` for O(log n) access to the highest key
    /// 2. Extracting the log ID from the last entry if it exists
    /// 3. Using the last purged log ID as fallback if no entries exist
    /// 4. Returning a LogState with both the last purged and last log IDs
    ///
    /// The BTreeMap's ordered nature makes finding the last entry efficient without needing
    /// to iterate through all entries.
    async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<C>> {
        // Get the last log entry efficiently using BTreeMap's ordering
        let last = self.log.iter().next_back().map(|(_, ent)| ent.log_id());

        let last_purged = self.last_purged_log_id.clone();

        // If there are no logs, use the last purged log ID as the last log ID
        let last = match last {
            None => last_purged.clone(),
            Some(x) => Some(x),
        };

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last,
        })
    }

    /// Saves the last committed log id to storage.
    ///
    /// # Optional feature
    ///
    /// If the state machine flushes state to disk before
    /// returning from `apply()`, then the application does not need to implement this method.
    /// Otherwise, this method is also optional(but not recommended), but your application has to
    /// deal with state reversion of state machine carefully upon restart.
    ///
    /// # Implementation Details
    ///
    /// This implementation simply stores the committed log ID in memory:
    /// 1. Updates the `committed` field with the provided log ID
    /// 2. Returns immediately since no persistence is required
    ///
    /// The in-memory nature means this information is lost on restart, which is acceptable
    /// for testing and example scenarios where this implementation is typically used.
    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<C>>,
    ) -> Result<(), StorageError<C>> {
        // Store the committed log ID in memory
        self.committed = committed;
        Ok(())
    }

    /// Return the last saved committed log id by [`Self::save_committed`].
    ///
    /// # Implementation Details
    ///
    /// This implementation simply returns a clone of the in-memory committed log ID:
    /// 1. Clones the `committed` field to avoid borrowing issues
    /// 2. Returns the cloned value wrapped in a Result
    ///
    /// The clone operation is efficient for LogId types and avoids lifetime complications.
    async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, StorageError<C>> {
        // Return a clone of the committed log ID from memory
        Ok(self.committed.clone())
    }

    /// Save vote to storage.
    ///
    /// ### To ensure correctness:
    ///
    /// The vote must be persisted on disk before returning.
    ///
    /// # Implementation Details
    ///
    /// This implementation stores the vote in memory:
    /// 1. Clones the provided vote and stores it in the `vote` field
    /// 2. Returns immediately since no disk persistence is required for this in-memory implementation
    ///
    /// Note: While the trait documentation mentions disk persistence, this in-memory implementation
    /// is designed for testing and examples where persistence across restarts is not required.
    async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), StorageError<C>> {
        // Store the vote in memory by cloning it
        self.vote = Some(vote.clone());
        Ok(())
    }

    /// Return the last saved vote by [`Self::save_vote`].
    ///
    /// A log reader must also be able to read the last saved vote by [`RaftLogStorage::save_vote`],
    /// See: [log-stream](`crate::docs::protocol::replication::log_stream`)
    ///
    /// [`RaftLogStorage::save_vote`]: crate::storage::RaftLogStorage::save_vote
    ///
    /// # Implementation Details
    ///
    /// This implementation simply returns a clone of the in-memory vote:
    /// 1. Clones the `vote` field to avoid borrowing issues
    /// 2. Returns the cloned value wrapped in a Result
    ///
    /// The clone operation is efficient for Vote types and provides the caller with an owned value.
    async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, StorageError<C>> {
        // Return a clone of the vote from memory
        Ok(self.vote.clone())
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
    /// This implementation appends log entries to the in-memory BTreeMap by:
    /// 1. Iterating through each entry and inserting it into the BTreeMap using the entry's index as the key
    /// 2. The BTreeMap automatically maintains ordering and handles overwrites if the same index is inserted
    /// 3. Immediately calling the callback with success since all operations are in-memory
    /// 4. Returning success since no actual I/O is performed
    ///
    /// The implementation satisfies the Raft requirement that entries are immediately readable
    /// after insertion into the BTreeMap. Since this is an in-memory implementation, "persistence"
    /// is achieved immediately upon insertion, so the callback is called right away.
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), StorageError<C>>
    where
        I: IntoIterator<Item = C::Entry>,
    {
        // Insert each entry into the BTreeMap using its index as the key
        for entry in entries {
            self.log.insert(entry.index(), entry);
        }

        // Since this is in-memory storage, entries are immediately "persisted"
        // Call the callback to indicate IO completion
        callback.io_completed(Ok(()));

        Ok(())
    }

    async fn truncate(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
        let keys = self
            .log
            .range(log_id.index()..)
            .map(|(k, _v)| *k)
            .collect::<Vec<_>>();
        for key in keys {
            self.log.remove(&key);
        }

        Ok(())
    }

    async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
        {
            let ld = &mut self.last_purged_log_id;
            assert!(ld.as_ref() <= Some(&log_id));
            *ld = Some(log_id.clone());
        }

        {
            let keys = self
                .log
                .range(..=log_id.index())
                .map(|(k, _v)| *k)
                .collect::<Vec<_>>();
            for key in keys {
                self.log.remove(&key);
            }
        }

        Ok(())
    }
}

mod impl_log_store {
    use std::fmt::Debug;
    use std::ops::RangeBounds;

    use openraft::LogState;
    use openraft::RaftLogReader;
    use openraft::RaftTypeConfig;
    use openraft::StorageError;
    use openraft::alias::LogIdOf;
    use openraft::alias::VoteOf;
    use openraft::storage::IOFlushed;
    use openraft::storage::RaftLogStorage;

    use crate::log_store::LogStore;

    impl<C: RaftTypeConfig> RaftLogReader<C> for LogStore<C>
    where
        C::Entry: Clone,
    {
        async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug>(
            &mut self,
            range: RB,
        ) -> Result<Vec<C::Entry>, StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.try_get_log_entries(range).await
        }

        async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.read_vote().await
        }
    }

    impl<C: RaftTypeConfig> RaftLogStorage<C> for LogStore<C>
    where
        C::Entry: Clone,
    {
        type LogReader = Self;

        async fn get_log_state(&mut self) -> Result<LogState<C>, StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.get_log_state().await
        }

        async fn save_committed(
            &mut self,
            committed: Option<LogIdOf<C>>,
        ) -> Result<(), StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.save_committed(committed).await
        }

        async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.read_committed().await
        }

        async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.save_vote(vote).await
        }

        async fn append<I>(
            &mut self,
            entries: I,
            callback: IOFlushed<C>,
        ) -> Result<(), StorageError<C>>
        where
            I: IntoIterator<Item = C::Entry>,
        {
            let mut inner = self.inner.lock().await;
            inner.append(entries, callback).await
        }

        async fn truncate(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.truncate(log_id).await
        }

        async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), StorageError<C>> {
            let mut inner = self.inner.lock().await;
            inner.purge(log_id).await
        }

        async fn get_log_reader(&mut self) -> Self::LogReader {
            self.clone()
        }
    }
}
