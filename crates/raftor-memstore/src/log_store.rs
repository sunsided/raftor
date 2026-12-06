//! Provides `LogStore`, an in-memory implementation of `RaftLogStorage` for testing and examples.
//!
//! This module implements a simple, non-persistent log storage for the Raft consensus protocol using
//! Rust's standard collections. It stores log entries and metadata in memory using a `BTreeMap` and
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
//! - Truncating logs (removing entries after a specific index) using `BTreeMap` range operations
//! - Purging logs (removing entries up to a specific index) with metadata tracking
//! - Managing votes and other metadata with simple in-memory storage
//!
//! Unlike the `RocksDB` implementation, this storage does not persist across process restarts
//! and is primarily intended for testing, examples, and learning purposes.
//!
//! ## Developer Guide
//!
//! ### Performance Characteristics
//!
//! - **Memory usage**: All data is kept in memory, so memory usage grows with log size
//! - **Access patterns**: `BTreeMap` provides O(log n) access and efficient range operations
//! - **Concurrency**: Single Mutex protects all operations, which may limit concurrent access
//! - **No I/O overhead**: All operations are purely in-memory with no disk I/O
//!
//! ### Customization Points
//!
//! To adapt this implementation:
//!
//! 1. **Storage backend**: Replace `BTreeMap` with other collections for different performance characteristics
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
use std::io;
use std::ops::RangeBounds;
use std::sync::Arc;

use openraft::LogState;
use openraft::RaftTypeConfig;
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
/// The implementation uses a `BTreeMap` to store log entries with log indices as keys,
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
/// - A `BTreeMap` for storing log entries with efficient range operations
/// - Metadata fields for tracking Raft state (last purged, committed, vote)
///
/// All operations on this struct are synchronous and purely in-memory.
/// Thread safety is provided by the outer `LogStore` struct through a Mutex.
#[derive(Debug)]
pub struct LogStoreInner<C: RaftTypeConfig> {
    /// The last purged log id.
    ///
    /// This tracks the highest log ID that has been purged from storage.
    /// Entries at or before this ID are considered permanently removed.
    last_purged_log_id: Option<LogIdOf<C>>,

    /// The Raft log entries stored as a `BTreeMap`.
    ///
    /// Uses log index (u64) as the key for efficient range queries and ordered iteration.
    /// The `BTreeMap` ensures entries are always stored in index order.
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
    /// This implementation uses `BTreeMap`'s range functionality to efficiently retrieve log entries:
    /// 1. It uses the `BTreeMap`'s `range()` method with the provided range bounds
    /// 2. It maps over the key-value pairs, extracting and cloning the entry values
    /// 3. It collects the results into a vector and returns them
    ///
    /// The `BTreeMap`'s range operation is efficient (O(log n + k) where k is the number of entries)
    /// and leverages the natural ordering of log indices for fast range queries.
    fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug>(
        &mut self,
        range: RB,
    ) -> Vec<C::Entry>
    where
        C::Entry: Clone,
    {
        // Use BTreeMap's efficient range operation to get entries in the specified range
        self.log
            .range(range.clone())
            .map(|(_, val)| val.clone())
            .collect::<Vec<_>>()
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
    /// 1. Finding the last log entry using `BTreeMap`'s `iter().next_back()` for O(log n) access to the highest key
    /// 2. Extracting the log ID from the last entry if it exists
    /// 3. Using the last purged log ID as fallback if no entries exist
    /// 4. Returning a `LogState` with both the last purged and last log IDs
    ///
    /// The `BTreeMap`'s ordered nature makes finding the last entry efficient without needing
    /// to iterate through all entries.
    fn get_log_state(&mut self) -> LogState<C> {
        // Get the last log entry efficiently using BTreeMap's ordering
        let last = self.log.iter().next_back().map(|(_, ent)| ent.log_id());

        let last_purged = self.last_purged_log_id.clone();

        // If there are no logs, use the last purged log ID as the last log ID
        let last = match last {
            None => last_purged.clone(),
            Some(x) => Some(x),
        };

        LogState {
            last_purged_log_id: last_purged,
            last_log_id: last,
        }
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
    fn save_committed(&mut self, committed: Option<LogIdOf<C>>) {
        // Store the committed log ID in memory
        self.committed = committed;
    }

    /// Return the last saved committed log id by [`Self::save_committed`].
    ///
    /// # Implementation Details
    ///
    /// This implementation simply returns a clone of the in-memory committed log ID:
    /// 1. Clones the `committed` field to avoid borrowing issues
    /// 2. Returns the cloned value wrapped in a Result
    ///
    /// The clone operation is efficient for `LogId` types and avoids lifetime complications.
    fn read_committed(&mut self) -> Option<LogIdOf<C>> {
        // Return a clone of the committed log ID from memory
        self.committed.clone()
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
    fn save_vote(&mut self, vote: &VoteOf<C>) {
        // Store the vote in memory by cloning it
        self.vote = Some(vote.clone());
    }

    /// Return the last saved vote by [`Self::save_vote`].
    ///
    /// A log reader must also be able to read the last saved vote by [`RaftLogStorage::save_vote`],
    /// See openraft's log-stream protocol docs
    ///
    /// [`RaftLogStorage::save_vote`]: openraft::storage::RaftLogStorage::save_vote
    ///
    /// # Implementation Details
    ///
    /// This implementation simply returns a clone of the in-memory vote:
    /// 1. Clones the `vote` field to avoid borrowing issues
    /// 2. Returns the cloned value wrapped in a Result
    ///
    /// The clone operation is efficient for Vote types and provides the caller with an owned value.
    fn read_vote(&mut self) -> Option<VoteOf<C>> {
        // Return a clone of the vote from memory
        self.vote.clone()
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
    /// This implementation appends log entries to the in-memory `BTreeMap` by:
    /// 1. Iterating through each entry and inserting it into the `BTreeMap` using the entry's index as the key
    /// 2. The `BTreeMap` automatically maintains ordering and handles overwrites if the same index is inserted
    /// 3. Immediately calling the callback with success since all operations are in-memory
    /// 4. Returning success since no actual I/O is performed
    ///
    /// The implementation satisfies the Raft requirement that entries are immediately readable
    /// after insertion into the `BTreeMap`. Since this is an in-memory implementation, "persistence"
    /// is achieved immediately upon insertion, so the callback is called right away.
    fn append<I>(&mut self, entries: I, callback: IOFlushed<C>)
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
    }

    /// Truncate logs after `last_log_id`, exclusive; `None` removes every entry
    ///
    /// ### To ensure correctness:
    ///
    /// - It must not leave a **hole** in logs.
    ///
    /// # Implementation Details
    ///
    /// This implementation removes all log entries after `last_log_id` by:
    /// 1. Using `BTreeMap`'s `range()` method to find all entries after `last_log_id`
    /// 2. Collecting the keys into a vector to avoid borrowing conflicts during removal
    /// 3. Iterating through the collected keys and removing each entry from the `BTreeMap`
    /// 4. Returning success since all operations are in-memory
    ///
    /// The two-phase approach (collect keys, then remove) is necessary to avoid borrowing
    /// the `BTreeMap` mutably while iterating over it. This maintains log consistency by
    /// ensuring no gaps are left in the remaining log sequence.
    fn truncate_after(&mut self, last_log_id: Option<LogIdOf<C>>) {
        // No entry can follow the largest possible index, so there is nothing to remove.
        let Some(start) = last_log_id.map_or(Some(0), |log_id| log_id.index().checked_add(1))
        else {
            return;
        };

        // Collect keys to remove to avoid borrowing conflicts
        let keys = self
            .log
            .range(start..)
            .map(|(k, _v)| *k)
            .collect::<Vec<_>>();

        // Remove each entry from the BTreeMap
        for key in keys {
            self.log.remove(&key);
        }
    }

    /// Purge logs upto `log_id`, inclusive
    ///
    /// ### To ensure correctness:
    ///
    /// - It must not leave a **hole** in logs.
    ///
    /// # Implementation Details
    ///
    /// This implementation removes log entries from the beginning up to and including the specified `log_id` by:
    /// 1. First updating the `last_purged_log_id` to track which logs have been removed
    /// 2. Rejecting a purge point behind the previous one with an `InvalidInput` error
    /// 3. Using `BTreeMap`'s `range(..=log_id.index())` to find all entries up to and including the specified index
    /// 4. Collecting keys and removing entries in a two-phase approach to avoid borrowing conflicts
    /// 5. Removing each entry from the `BTreeMap` individually
    ///
    /// Unlike truncate, purge removes entries from the beginning of the log and updates metadata
    /// to track the last purged log ID. This allows openraft to know that earlier entries have
    /// been removed and should be ignored during recovery. The operation maintains log consistency
    /// by ensuring no gaps exist in the remaining entries.
    fn purge(&mut self, log_id: &LogIdOf<C>) -> Result<(), io::Error> {
        {
            let ld = &mut self.last_purged_log_id;
            if ld.as_ref() > Some(log_id) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("purge point {log_id} is behind the previous one"),
                ));
            }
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

/// Trait implementations for the in-memory log store.
///
/// This module contains the implementations of the openraft storage traits for the `LogStore` type.
/// The implementations provide a thread-safe, in-memory storage solution for Raft log entries and metadata.
///
/// ## Implementation Strategy
///
/// All trait methods are implemented as thin wrappers around the corresponding methods in `LogStoreInner`.
/// The wrapper pattern provides:
/// - **Thread safety**: Each method acquires a mutex lock before delegating to the inner implementation
/// - **Async compatibility**: Methods are async to support the openraft trait requirements
/// - **Error propagation**: Errors from the inner implementation are passed through unchanged
///
/// ## Concurrency Model
///
/// The implementation uses a single `Arc<Mutex<LogStoreInner>>` to protect all operations:
/// - **Serialized access**: All operations are serialized through the mutex, ensuring consistency
/// - **Cloneable handles**: Multiple `LogStore` instances can share the same underlying storage
/// - **Async-friendly**: Uses `tokio::sync::Mutex` for async-compatible locking
///
/// ## Performance Characteristics
///
/// - **Lock contention**: All operations acquire the same mutex, which may limit concurrent throughput
/// - **Memory efficiency**: No additional data copying beyond cloning for thread safety
/// - **Fast operations**: All underlying operations are in-memory with no I/O overhead
///
/// ## Developer Notes
///
/// When extending this implementation:
/// - Consider more granular locking if concurrent access becomes a bottleneck
/// - The inner implementation handles all the actual logic; these are just async wrappers
/// - Error handling is delegated to the inner implementation for consistency
mod impl_log_store {
    use std::fmt::Debug;
    use std::io;
    use std::ops::RangeBounds;

    use openraft::LogState;
    use openraft::RaftLogReader;
    use openraft::RaftTypeConfig;
    use openraft::alias::LogIdOf;
    use openraft::alias::VoteOf;
    use openraft::storage::IOFlushed;
    use openraft::storage::RaftLogStorage;

    use crate::log_store::LogStore;

    /// A trait defining the interface for a Raft log subsystem.
    ///
    /// This interface is accessed read-only by replication sub task: `ReplicationCore`.
    ///
    /// A log reader must also be able to read the last saved vote by [`RaftLogStorage::save_vote`],
    /// See openraft's log-stream protocol docs.
    ///
    /// Typically, the log reader implementation as such will be hidden behind an `Arc<T>` and
    /// this interface implemented on the `Arc<T>`. It can be co-implemented with [`RaftLogStorage`]
    /// interface on the same cloneable object, if the underlying state machine is anyway synchronized.
    ///
    /// [`RaftLogStorage`]: openraft::storage::RaftLogStorage
    /// [`RaftLogStorage::save_vote`]: openraft::storage::RaftLogStorage::save_vote
    ///
    /// # In-Memory Implementation
    ///
    /// The `LogStore` implements this trait by:
    /// - Using a `BTreeMap` to store and retrieve log entries efficiently
    /// - Providing thread-safe access through mutex-protected operations
    /// - Supporting cloning for concurrent access by multiple replication tasks
    /// - Maintaining all data in memory for fast access with no I/O overhead
    impl<C: RaftTypeConfig> RaftLogReader<C> for LogStore<C>
    where
        C::Entry: Clone,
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
        ///   `io::Error`.
        ///
        /// - The read operation must be transactional. That is, it should not reflect any state changes
        ///   that occur after the read operation has commenced.
        ///
        /// # Implementation Details
        ///
        /// This implementation provides thread-safe access to log entries by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating the actual retrieval to `LogStoreInner::try_get_log_entries`
        /// 3. The inner implementation uses `BTreeMap`'s efficient range operations for fast retrieval
        /// 4. Returning the results after releasing the lock automatically
        ///
        /// The mutex ensures that the read operation is atomic and consistent, preventing
        /// concurrent modifications from affecting the result. The async lock allows other
        /// tasks to proceed while waiting for lock acquisition.
        async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug>(
            &mut self,
            range: RB,
        ) -> Result<Vec<C::Entry>, io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which handles the actual BTreeMap operations
            Ok(inner.try_get_log_entries(range))
        }

        /// Return the last saved vote by [`RaftLogStorage::save_vote`].
        ///
        /// A log reader must also be able to read the last saved vote by [`RaftLogStorage::save_vote`],
        /// See openraft's log-stream protocol docs
        ///
        /// [`RaftLogStorage::save_vote`]: openraft::storage::RaftLogStorage::save_vote
        ///
        /// # Implementation Details
        ///
        /// This implementation provides thread-safe access to the stored vote by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating the actual retrieval to `LogStoreInner::read_vote`
        /// 3. The inner implementation returns a clone of the in-memory vote data
        /// 4. Returning the result after releasing the lock automatically
        ///
        /// The mutex ensures that the read operation is atomic and consistent with any
        /// concurrent vote updates. The vote is stored as an `Option<VoteOf<C>>` in memory,
        /// making retrieval very fast with no I/O overhead.
        async fn read_vote(&mut self) -> Result<Option<VoteOf<C>>, io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which returns a clone of the stored vote
            Ok(inner.read_vote())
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
    /// # In-Memory Implementation
    ///
    /// The `LogStore` implements this trait by:
    /// - Using a `BTreeMap` to store log entries with efficient range operations for truncate/purge
    /// - Ensuring durability through immediate in-memory availability (no persistence delay)
    /// - Leveraging `BTreeMap`'s range operations for efficient log truncation and purging
    /// - Maintaining atomic updates for critical metadata like votes through mutex protection
    /// - Serializing operations through the single mutex to ensure correctness requirements
    impl<C: RaftTypeConfig> RaftLogStorage<C> for LogStore<C>
    where
        C::Entry: Clone,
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
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::get_log_state` which uses `BTreeMap`'s efficient ordering
        /// 3. The inner implementation uses `iter().next_back()` for O(log n) access to the last entry
        /// 4. Returns a `LogState` with both the last purged and last log IDs
        ///
        /// The `BTreeMap`'s ordered nature makes finding the last entry efficient without needing
        /// to iterate through all entries. The mutex ensures atomic access to both the log entries
        /// and the last purged log ID metadata.
        async fn get_log_state(&mut self) -> Result<LogState<C>, io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which efficiently finds the last entry
            Ok(inner.get_log_state())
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
        /// See openraft's log-pointer docs, section "optionally persisted committed".
        ///
        ///
        /// # Implementation Details
        ///
        /// This implementation stores the committed log ID in memory by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::save_committed` which updates the in-memory field
        /// 3. The inner implementation simply stores the value in the `committed` field
        /// 4. Returns immediately since no persistence is required for this in-memory implementation
        ///
        /// The in-memory nature means this information is lost on restart, which is acceptable
        /// for testing and example scenarios where this implementation is typically used.
        async fn save_committed(&mut self, committed: Option<LogIdOf<C>>) -> Result<(), io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which updates the in-memory committed field
            inner.save_committed(committed);
            Ok(())
        }

        /// Return the last saved committed log id by [`Self::save_committed`].
        ///
        /// # Implementation Details
        ///
        /// This implementation retrieves the committed log ID from memory by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::read_committed` which returns a clone of the stored value
        /// 3. The inner implementation clones the `committed` field to avoid borrowing issues
        /// 4. Returns the cloned value wrapped in a Result
        ///
        /// The clone operation is efficient for `LogId` types and provides the caller with an owned value.
        /// Since this is an in-memory implementation, the retrieval is very fast with no I/O overhead.
        async fn read_committed(&mut self) -> Result<Option<LogIdOf<C>>, io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which returns a clone of the committed log ID
            Ok(inner.read_committed())
        }

        /// Save vote to storage.
        ///
        /// ### To ensure correctness:
        ///
        /// The vote must be persisted on disk before returning.
        ///
        /// # Implementation Details
        ///
        /// This implementation stores the vote in memory by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::save_vote` which clones and stores the vote
        /// 3. The inner implementation stores the vote in the `vote` field as `Some(vote.clone())`
        /// 4. Returns immediately since no disk persistence is required for this in-memory implementation
        ///
        /// Note: While the trait documentation mentions disk persistence, this in-memory implementation
        /// is designed for testing and examples where persistence across restarts is not required.
        /// The mutex ensures that vote updates are atomic and consistent with other operations.
        async fn save_vote(&mut self, vote: &VoteOf<C>) -> Result<(), io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which clones and stores the vote
            inner.save_vote(vote);
            Ok(())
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
        /// This implementation appends log entries to the in-memory `BTreeMap` by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::append` which handles the actual insertion
        /// 3. The inner implementation inserts each entry into the `BTreeMap` using the entry's index as the key
        /// 4. Immediately calling the callback with success since all operations are in-memory
        /// 5. The `BTreeMap` automatically maintains ordering and handles overwrites if the same index is inserted
        ///
        /// The implementation satisfies the Raft requirement that entries are immediately readable
        /// after insertion into the `BTreeMap`. Since this is an in-memory implementation, "persistence"
        /// is achieved immediately upon insertion, so the callback is called right away.
        async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> Result<(), io::Error>
        where
            I: IntoIterator<Item = C::Entry>,
        {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which handles BTreeMap insertion and callback
            inner.append(entries, callback);
            Ok(())
        }

        /// Truncate logs after `last_log_id`, exclusive; `None` removes every entry
        ///
        /// ### To ensure correctness:
        ///
        /// - It must not leave a **hole** in logs.
        ///
        /// # Implementation Details
        ///
        /// This implementation removes all log entries after `last_log_id` by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::truncate_after` which handles the `BTreeMap` range operations
        /// 3. The inner implementation uses `BTreeMap`'s `range()` method to find entries after `last_log_id`
        /// 4. Collecting keys to remove in a separate step to avoid borrowing conflicts
        /// 5. Removing each entry from the `BTreeMap` individually
        ///
        /// The two-phase approach (collect keys, then remove) is necessary to avoid borrowing
        /// the `BTreeMap` mutably while iterating over it. This maintains log consistency by
        /// ensuring no gaps are left in the remaining log sequence.
        async fn truncate_after(
            &mut self,
            last_log_id: Option<LogIdOf<C>>,
        ) -> Result<(), io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which handles BTreeMap range operations
            inner.truncate_after(last_log_id);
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
        /// This implementation removes log entries from the beginning up to and including the specified `log_id` by:
        /// 1. Acquiring an exclusive lock on the inner storage using `self.inner.lock().await`
        /// 2. Delegating to `LogStoreInner::purge` which handles both metadata updates and entry removal
        /// 3. The inner implementation first updates the `last_purged_log_id` to track which logs have been removed
        /// 4. Using `BTreeMap`'s `range(..=log_id.index())` to find all entries up to and including the specified index
        /// 5. Collecting keys and removing entries in a two-phase approach to avoid borrowing conflicts
        ///
        /// Unlike truncate, purge removes entries from the beginning of the log and updates metadata
        /// to track the last purged log ID. This allows openraft to know that earlier entries have
        /// been removed and should be ignored during recovery. The operation maintains log consistency
        /// by ensuring no gaps exist in the remaining entries.
        async fn purge(&mut self, log_id: LogIdOf<C>) -> Result<(), io::Error> {
            // Acquire exclusive access to the inner storage
            let mut inner = self.inner.lock().await;
            // Delegate to the inner implementation which handles metadata updates and entry removal
            inner.purge(&log_id)
        }

        /// Get the log reader.
        ///
        /// The method is intentionally async to give the implementation a chance to use asynchronous
        /// primitives to serialize access to the common internal object, if needed.
        ///
        /// # Implementation Details
        ///
        /// This implementation simply returns a clone of the `LogStore` itself, since it implements
        /// both `RaftLogStorage` and `RaftLogReader` traits. The cloning is efficient because:
        ///
        /// 1. The inner storage is wrapped in an `Arc<Mutex<LogStoreInner>>`, so only the reference count is incremented
        /// 2. No actual data is copied, just the smart pointer references
        ///
        /// This approach allows multiple readers to access the log store concurrently without
        /// blocking each other for read operations, while still maintaining consistency through
        /// the shared mutex when accessing the underlying data.
        #[expect(
            clippy::unused_async_trait_impl,
            reason = "openraft's trait is async; handing out a clone needs no lock"
        )]
        async fn get_log_reader(&mut self) -> Self::LogReader {
            // Return a clone of this LogStore instance for concurrent read access
            // The Arc<Mutex<>> ensures thread-safe access to the shared inner storage
            self.clone()
        }
    }
}
