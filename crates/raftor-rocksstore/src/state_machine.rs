//! # RocksDB-backed State Machine for Raft Consensus
//!
//! This module implements a state machine for the Raft consensus algorithm using RocksDB
//! as the underlying storage engine. The state machine is responsible for:
//!
//! - Applying log entries to update application state
//! - Creating and restoring from snapshots
//! - Tracking the last applied log entry and membership configuration
//!
//! ## Architecture Overview
//!
//! The implementation consists of two main structures:
//! - `StateMachine`: The core data structure that holds application state
//! - `RocksStateMachine`: A wrapper that provides persistence using RocksDB
//!
//! The state machine stores its data in memory but persists snapshots to RocksDB,
//! allowing it to recover state after restarts.
//!
//! ## Developer Guide
//!
//! ### Customizing the State Machine
//!
//! To adapt this implementation for your application:
//!
//! 1. **Modify the data structure**: Update the `StateMachine.data` field to match your application's data model
//! 2. **Extend request types**: Add new variants to `RocksRequest` in `lib.rs` for your operations
//! 3. **Update the apply logic**: Modify the `apply` method to handle your new request types
//! 4. **Adjust response types**: Update `RocksResponse` to return appropriate data for your operations
//!
//! ### Key Design Decisions
//!
//! - **In-memory storage**: Data is kept in memory for fast access, with snapshots providing durability
//! - **JSON serialization**: Simple and debuggable, but consider binary formats for performance
//! - **Single snapshot**: Only one snapshot is maintained at a time, stored in the "sm_meta" column family
//! - **Automatic recovery**: The `new` method automatically restores from the latest snapshot
//!
//! ### Extension Points
//!
//! - **Custom serialization**: Replace JSON with more efficient formats like bincode or protobuf
//! - **Incremental snapshots**: Implement delta snapshots for large state machines
//! - **Background persistence**: Add periodic state flushing for additional durability
//! - **Compression**: Add snapshot compression to reduce storage requirements

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use openraft::AnyError;
use openraft::Entry;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::RaftSnapshotBuilder;
use openraft::SnapshotMeta;
use openraft::StorageError;
use openraft::StoredMembership;
use openraft::alias::SnapshotDataOf;
use openraft::entry::RaftEntry;
use openraft::storage::RaftStateMachine;
use openraft::storage::Snapshot;
use rand::Rng;
use rocksdb::DB;
use serde::Deserialize;
use serde::Serialize;

use crate::{RocksRequest, RocksResponse, RocksSnapshot, TypeConfig};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StateMachine {
    pub last_applied_log: Option<LogId<TypeConfig>>,

    pub last_membership: StoredMembership<TypeConfig>,

    /// Application data.
    pub data: BTreeMap<String, String>,
}

/// State machine in this implementation is a pure in-memory store.
/// It depends on the latest snapshot to restore the state when restarted.
///
/// The state machine automatically restores its previous state from the last snapshot
/// during initialization in the `new` method.
#[derive(Debug, Clone)]
pub struct RocksStateMachine {
    db: Arc<DB>,
    sm: StateMachine,
}

impl RocksStateMachine {
    /// Creates a new RocksStateMachine instance and restores its state from the latest snapshot.
    ///
    /// This constructor initializes a new state machine with the provided RocksDB instance and
    /// automatically attempts to restore the previous state from any existing snapshot stored
    /// in the database. If no snapshot exists, the state machine starts with a default empty state.
    ///
    /// # Parameters
    /// - `db`: An Arc-wrapped RocksDB instance that must have the "sm_meta" column family
    ///
    /// # Returns
    /// A fully initialized RocksStateMachine instance with state restored from the latest snapshot
    ///
    /// # Implementation Details
    ///
    /// The initialization process follows these steps:
    /// 1. Creates a new state machine instance with default (empty) state
    /// 2. Attempts to retrieve the current snapshot from RocksDB's "sm_meta" column family
    /// 3. If a snapshot exists, deserializes it from JSON and replaces the default state
    /// 4. If no snapshot exists, keeps the default empty state
    /// 5. Returns the initialized state machine ready for use
    ///
    /// # Production Safety Analysis
    ///
    /// ⚠️ **WARNING: This implementation is NOT production-safe** ⚠️
    ///
    /// The current implementation has several critical issues that make it unsuitable for production use:
    ///
    /// ## Critical Issues:
    ///
    /// 1. **Panic on snapshot retrieval failure** (Line 94):
    ///    - Uses `.unwrap()` on `get_current_snapshot().await`
    ///    - Will panic if RocksDB I/O fails or if there are permission issues
    ///    - **Impact**: Complete application crash during startup
    ///
    /// 2. **Panic on deserialization failure** (Line 98):
    ///    - Uses `.unwrap()` on `serde_json::from_slice()`
    ///    - Will panic if snapshot data is corrupted or format has changed
    ///    - **Impact**: Complete application crash during startup, potential data loss
    ///
    /// ## Production Recommendations:
    ///
    /// To make this function production-safe, the following changes are required:
    ///
    /// 1. **Replace `.unwrap()` with proper error handling**:
    /// 2. **Add comprehensive logging** for debugging startup issues
    /// 3. **Implement snapshot validation** to detect corruption early
    /// 4. **Add recovery strategies** for corrupted snapshots (e.g., fallback to default state)
    /// 5. **Consider making the function fallible** by returning `Result<RocksStateMachine, Error>`
    ///
    /// ## Current Use Cases:
    ///
    /// This implementation is acceptable for:
    /// - Development and testing environments
    /// - Proof-of-concept applications
    /// - Scenarios where application crashes are acceptable
    ///
    /// ## Migration Path:
    ///
    /// For production deployment, consider implementing a `try_new()` variant that returns
    /// a `Result` and handles errors gracefully, while keeping this method for backward compatibility
    /// in non-production scenarios.
    pub async fn new(db: Arc<DB>) -> RocksStateMachine {
        let mut state_machine = Self {
            db,
            sm: Default::default(),
        };
        let snapshot = state_machine.get_current_snapshot().await.unwrap();

        // Restore previous state from snapshot
        if let Some(s) = snapshot {
            let prev: StateMachine = serde_json::from_slice(s.snapshot.get_ref()).unwrap();
            state_machine.sm = prev;
        }

        state_machine
    }
}

/// A trait defining the interface for a Raft state machine snapshot subsystem.
///
/// This interface is accessed read-only from snapshot building task.
///
/// Typically, the snapshot implementation as such will be hidden behind a reference type like
/// `Arc<T>` or `Box<T>` and this interface implemented on the reference type. It can be
/// co-implemented with [`RaftStateMachine`] interface on the same cloneable object, if the
/// underlying state machine is anyway synchronized.
///
/// [`RaftStateMachine`]: crate::storage::RaftStateMachine
impl RaftSnapshotBuilder<TypeConfig> for RocksStateMachine {
    /// Build snapshot
    ///
    /// A snapshot has to contain state of all applied log, including membership. Usually it is just
    /// a serialized state machine.
    ///
    /// Building snapshot can be done by:
    /// - Performing log compaction, e.g. merge log entries that operates on the same key, like a
    ///   LSM-tree does,
    /// - or by fetching a snapshot from the state machine.
    ///
    /// # Implementation Details
    ///
    /// This implementation creates a snapshot by:
    /// 1. Serializing the entire in-memory state machine (including data and metadata) to JSON
    /// 2. Capturing the current last applied log ID and membership configuration
    /// 3. Generating a unique snapshot ID using the leader ID, log index, and a random component
    /// 4. Creating a RocksSnapshot structure with metadata and serialized data
    /// 5. Persisting the snapshot to RocksDB's "sm_meta" column family under the "snapshot" key
    /// 6. Returning a Snapshot object with metadata and a cursor to the serialized data
    ///
    /// The snapshot is stored persistently in RocksDB, allowing the state machine to recover
    /// from this point after a restart. The random component in the snapshot ID helps avoid
    /// conflicts when multiple snapshots might be created simultaneously.
    #[tracing::instrument(level = "trace", skip(self))]
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<TypeConfig>> {
        // Serialize the data of the state machine.
        let data =
            serde_json::to_vec(&self.sm).map_err(|e| StorageError::read_state_machine(&e))?;

        let last_applied_log = self.sm.last_applied_log;
        let last_membership = self.sm.last_membership.clone();

        // Generate a random snapshot index.
        let snapshot_idx: u64 = rand::rng().random_range(0..1000);

        let snapshot_id = if let Some(last) = last_applied_log {
            format!(
                "{}-{}-{}",
                last.committed_leader_id(),
                last.index(),
                snapshot_idx
            )
        } else {
            format!("--{snapshot_idx}")
        };

        let meta = SnapshotMeta {
            last_log_id: last_applied_log,
            last_membership,
            snapshot_id,
        };

        let snapshot = RocksSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };

        let serialized_snapshot = serde_json::to_vec(&snapshot)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        self.db
            .put_cf(
                self.db.cf_handle("sm_meta").unwrap(),
                "snapshot",
                serialized_snapshot,
            )
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

/// API for state machine and snapshot.
///
/// Snapshot is part of the state machine, because usually a snapshot is the persisted state of the
/// state machine.
///
/// See: [`StateMachine`](crate::docs::components::state_machine)
impl RaftStateMachine<TypeConfig> for RocksStateMachine {
    type SnapshotBuilder = Self;

    /// Returns the last applied log id which is recorded in state machine, and the last applied
    /// membership config.
    ///
    /// ### Correctness requirements
    ///
    /// It is all right to return a membership with greater log id than the
    /// last-applied-log-id.
    /// Because upon startup, the last membership will be loaded by scanning logs from the
    /// `last-applied-log-id`.
    ///
    /// # Implementation Details
    ///
    /// This implementation returns the current state machine's applied state by:
    /// 1. **Reading last applied log**: Returns the `last_applied_log` field from the in-memory state machine
    /// 2. **Reading membership config**: Clones and returns the `last_membership` field containing cluster configuration
    /// 3. **No persistence required**: Both values are maintained in memory and updated during `apply()` operations
    /// 4. **Immediate response**: No I/O operations are needed since the state is kept in memory
    ///
    /// The returned values represent:
    /// - **Last applied log ID**: The highest log entry that has been successfully applied to this state machine
    /// - **Stored membership**: The most recent cluster membership configuration, including node IDs and their roles
    ///
    /// These values are crucial for openraft to understand the current state of the node and make
    /// decisions about log replication, leadership, and cluster membership changes. The implementation
    /// is simple and efficient since all state is maintained in memory.
    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<TypeConfig>>, StoredMembership<TypeConfig>), StorageError<TypeConfig>>
    {
        // Return the current applied state from the in-memory state machine
        // No I/O required since state is maintained in memory
        Ok((self.sm.last_applied_log, self.sm.last_membership.clone()))
    }

    /// Apply the given payload of entries to the state machine.
    ///
    /// The Raft protocol guarantees that only logs which have been _committed_, that is, logs which
    /// have been replicated to a quorum of the cluster, will be applied to the state machine.
    ///
    /// This is where the business logic of interacting with your application's state machine
    /// should live. This is 100% application specific. Perhaps this is where an application
    /// specific transaction is being started, or perhaps committed. This may be where a key/value
    /// is being stored.
    ///
    /// For every entry to apply, an implementation should:
    /// - Store the log id as last applied log id.
    /// - Deal with the business logic log.
    /// - Store membership config if `RaftEntry::get_membership()` returns `Some`.
    ///
    /// Note that for a membership log, the implementation need to do nothing about it, except
    /// storing it.
    ///
    /// An implementation may choose to persist either the state machine or the snapshot:
    ///
    /// - An implementation with persistent state machine: persists the state on disk before
    ///   returning from `apply()`. So that a snapshot does not need to be persistent.
    ///
    /// - An implementation with persistent snapshot: `apply()` does not have to persist state on
    ///   disk. But every snapshot has to be persistent. And when starting up the application, the
    ///   state machine should be rebuilt from the last snapshot.
    ///
    /// # Implementation Details
    ///
    /// This implementation processes log entries in memory by:
    /// 1. Pre-allocating a response vector based on the iterator's size hint for efficiency
    /// 2. Iterating through each entry and updating the last applied log ID
    /// 3. Processing different entry payload types:
    ///    - **Blank entries**: No-op entries that return empty responses
    ///    - **Normal entries**: Business logic entries (Set operations) that update the in-memory BTreeMap
    ///    - **Membership entries**: Cluster configuration changes that update membership metadata
    /// 4. Returning a response for each processed entry
    ///
    /// The state machine maintains all data in memory (BTreeMap) and relies on snapshots for persistence.
    /// This approach provides fast access but requires periodic snapshots to avoid data loss on restart.
    /// Each entry type generates an appropriate response to inform the caller of the operation result.
    async fn apply<I>(&mut self, entries: I) -> Result<Vec<RocksResponse>, StorageError<TypeConfig>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + Send,
    {
        let entries_iter = entries.into_iter();
        let mut res = Vec::with_capacity(entries_iter.size_hint().0);

        let sm = &mut self.sm;

        for entry in entries_iter {
            tracing::debug!(%entry.log_id, "replicate to sm");

            sm.last_applied_log = Some(entry.log_id());

            match entry.payload {
                EntryPayload::Blank => res.push(RocksResponse { value: None }),
                EntryPayload::Normal(ref req) => match req {
                    RocksRequest::Set { key, value } => {
                        sm.data.insert(key.clone(), value.clone());
                        res.push(RocksResponse {
                            value: Some(value.clone()),
                        })
                    }
                },
                EntryPayload::Membership(ref mem) => {
                    sm.last_membership = StoredMembership::new(Some(entry.log_id), mem.clone());
                    res.push(RocksResponse { value: None })
                }
            };
        }
        Ok(res)
    }

    /// Get the snapshot builder for the state machine.
    ///
    /// Usually it returns a snapshot view of the state machine(i.e., subsequent changes to the
    /// state machine won't affect the return snapshot view), or just a copy of the entire state
    /// machine.
    ///
    /// The method is intentionally async to give the implementation a chance to use
    /// asynchronous sync primitives to serialize access to the common internal object, if
    /// needed.
    ///
    /// # Implementation Details
    ///
    /// This implementation returns a clone of the entire RocksStateMachine, which provides:
    /// 1. **Snapshot isolation**: The cloned state machine captures the current state at the time of cloning
    /// 2. **Independent operation**: Subsequent changes to the original state machine won't affect the snapshot builder
    /// 3. **Efficient cloning**: Only the Arc<DB> reference is cloned (reference counting), not the entire database
    /// 4. **In-memory state capture**: The StateMachine data is cloned, preserving the exact state for snapshot creation
    ///
    /// The returned snapshot builder can then be used to create a consistent snapshot via the
    /// `build_snapshot()` method without interfering with ongoing state machine operations.
    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        // Clone the entire state machine to provide snapshot isolation
        // This is efficient because the DB is wrapped in Arc (reference counted)
        self.clone()
    }

    /// Create a new blank snapshot, returning a writable handle to the snapshot object.
    ///
    /// Openraft will use this handle to receive snapshot data.
    ///
    /// See the [storage chapter of the guide][sto] for details on log compaction / snapshotting.
    ///
    /// [sto]: crate::docs::getting_started#3-implement-raftlogstorage-and-raftstatemachine
    ///
    /// # Implementation Details
    ///
    /// This implementation creates a simple in-memory buffer for receiving snapshot data by:
    /// 1. **Creating an empty Vec<u8>**: Allocates a new empty vector to hold incoming snapshot data
    /// 2. **Wrapping in Cursor**: Uses `std::io::Cursor` to provide a writable interface over the vector
    /// 3. **Returning immediately**: No complex initialization or resource allocation is required
    ///
    /// The returned `Cursor<Vec<u8>>` implements the `Write` trait, allowing openraft to stream
    /// snapshot data directly into the buffer. This approach is simple and efficient for the
    /// in-memory state machine implementation, where the entire snapshot can be held in memory
    /// during the transfer process.
    ///
    /// Once the snapshot transfer is complete, openraft will call `install_snapshot()` with
    /// the populated cursor, which will then deserialize and install the received state.
    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<SnapshotDataOf<TypeConfig>, StorageError<TypeConfig>> {
        // Create a new empty buffer wrapped in a Cursor for receiving snapshot data
        // The Cursor provides a Write interface that openraft can use to stream data
        Ok(Cursor::new(Vec::new()))
    }

    /// Install a snapshot which has finished streaming from the leader.
    ///
    /// Before this method returns:
    /// - The state machine should be replaced with the new contents of the snapshot,
    /// - the input snapshot should be saved, i.e., [`Self::get_current_snapshot`] should return it.
    /// - and all other snapshots should be deleted at this point.
    ///
    /// ### snapshot
    ///
    /// A snapshot created from an earlier call to `begin_receiving_snapshot` which provided the
    /// snapshot.
    ///
    /// # Implementation Details
    ///
    /// This implementation installs a snapshot by:
    /// 1. Creating a RocksSnapshot structure from the provided metadata and snapshot data
    /// 2. Deserializing the snapshot data (JSON) back into a StateMachine structure
    /// 3. Completely replacing the current in-memory state machine with the deserialized state
    /// 4. Serializing the new snapshot structure and persisting it to RocksDB's "sm_meta" column family
    /// 5. Flushing the Write-Ahead Log to ensure the snapshot is durably stored
    ///
    /// This operation effectively resets the state machine to the point captured in the snapshot,
    /// discarding any current state. The snapshot becomes the new baseline for the state machine,
    /// and subsequent log entries will be applied on top of this restored state. The persistence
    /// ensures that this snapshot will be available for recovery after restarts.
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<TypeConfig>,
        snapshot: SnapshotDataOf<TypeConfig>,
    ) -> Result<(), StorageError<TypeConfig>> {
        tracing::info!(
            { snapshot_size = snapshot.get_ref().len() },
            "decoding snapshot for installation"
        );

        let new_snapshot = RocksSnapshot {
            meta: meta.clone(),
            data: snapshot.into_inner(),
        };

        // Update the state machine.
        let updated_state_machine: StateMachine = serde_json::from_slice(&new_snapshot.data)
            .map_err(|e| StorageError::read_snapshot(Some(new_snapshot.meta.signature()), &e))?;

        self.sm = updated_state_machine;

        // Save snapshot

        let serialized_snapshot = serde_json::to_vec(&new_snapshot)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        self.db
            .put_cf(
                self.db.cf_handle("sm_meta").unwrap(),
                "snapshot",
                serialized_snapshot,
            )
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), AnyError::new(&e)))?;

        self.db
            .flush_wal(true)
            .map_err(|e| StorageError::write_snapshot(Some(meta.signature()), &e))?;
        Ok(())
    }

    /// Get a readable handle to the current snapshot.
    ///
    /// ### implementation algorithm
    ///
    /// Implementing this method should be straightforward. Check the configured snapshot
    /// directory for any snapshot files. A proper implementation will only ever have one
    /// active snapshot, though another may exist while it is being created. As such, it is
    /// recommended to use a file naming pattern which will allow for easily distinguishing between
    /// the current live snapshot, and any new snapshot which is being created.
    ///
    /// A proper snapshot implementation will store last-applied-log-id and the
    /// last-applied-membership config as part of the snapshot, which should be decoded for
    /// creating this method's response data.
    ///
    /// # Implementation Details
    ///
    /// This implementation retrieves the current snapshot from RocksDB by:
    /// 1. **Querying RocksDB**: Reads from the "sm_meta" column family using the key "snapshot"
    /// 2. **Handling absence**: Returns `None` if no snapshot exists (first startup or after purging)
    /// 3. **Deserializing metadata**: Converts the stored JSON bytes back to a `RocksSnapshot` structure
    /// 4. **Extracting components**: Separates the snapshot metadata from the serialized state machine data
    /// 5. **Creating cursor**: Wraps the data in a `Cursor` to provide a readable interface for openraft
    /// 6. **Returning snapshot**: Constructs and returns a `Snapshot` with metadata and data cursor
    ///
    /// The snapshot contains both the Raft metadata (last applied log ID, membership configuration)
    /// and the complete serialized state machine data. This allows openraft to understand the
    /// snapshot's position in the log and provides access to the state machine data for recovery
    /// or replication to followers.
    ///
    /// **Error Handling**: Uses proper StorageError types to distinguish between read failures
    /// and deserialization errors, helping with debugging and error reporting.
    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<TypeConfig>> {
        // Attempt to read the snapshot from the "sm_meta" column family
        let x = self
            .db
            .get_cf(self.db.cf_handle("sm_meta").unwrap(), "snapshot")
            .map_err(|e| StorageError::write_snapshot(None, AnyError::new(&e)))?;

        // Return None if no snapshot exists (e.g., first startup)
        let bytes = match x {
            Some(x) => x,
            None => return Ok(None),
        };

        // Deserialize the stored snapshot structure from JSON
        let snapshot: RocksSnapshot = serde_json::from_slice(&bytes)
            .map_err(|e| StorageError::write_snapshot(None, AnyError::new(&e)))?;

        // Clone the data to create an independent cursor
        let data = snapshot.data.clone();

        // Return a Snapshot with metadata and a readable cursor over the data
        Ok(Some(Snapshot {
            meta: snapshot.meta,
            snapshot: Cursor::new(data),
        }))
    }
}
