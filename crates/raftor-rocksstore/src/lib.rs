//! This rocks-db backed storage implement the v2 storage API: [`RaftLogStorage`] and
//! [`RaftStateMachine`] traits. Its state machine is pure in-memory store with persisted
//! snapshot. In other words, `applying` a log entry does not flush data to disk at once.
//! These data will be flushed to disk when a snapshot is created.

pub mod log_store;
pub mod state_machine;

use std::path::Path;
use std::sync::Arc;

use log_store::RocksLogStore;
use openraft::RaftTypeConfig;
use openraft::SnapshotMeta;
use rocksdb::ColumnFamilyDescriptor;
use rocksdb::DB;
use rocksdb::Options;
use serde::Deserialize;
use serde::Serialize;
use state_machine::RocksStateMachine;

pub type RocksNodeId = u64;

openraft::declare_raft_types!(
    /// Declare the type configuration.
    pub TypeConfig:
        D = RocksRequest,
        R = RocksResponse,
        NodeId = RocksNodeId
);

/**
 * Here you will set the types of request that will interact with the raft nodes.
 * For example, the `Set` will be used to write data (key and value) to the raft database.
 * The `AddNode` will append a new node to the current existing shared list of nodes.
 * You will want to add any request that can write data in all nodes here.
 */
#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum RocksRequest {
    Set { key: String, value: String },
}

/**
 * Here you will define what type of answer you expect from reading the data of a node.
 * In this example it will return an optional value from a given key in
 * the `RocksRequest.Set`.
 */
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct RocksResponse {
    pub value: Option<String>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct RocksSnapshot {
    pub meta: SnapshotMeta<TypeConfig>,

    /// The data of the state machine at the time of this snapshot.
    pub data: Vec<u8>,
}

/// Create a pair of `RocksLogStore` and `RocksStateMachine` that are backed by the same RocksDB
/// instance.
///
/// This factory function creates a complete Raft storage solution by initializing both the log
/// storage and state machine components that share a single RocksDB database instance. This
/// design ensures data consistency and efficient resource utilization.
///
/// ## Database Structure
///
/// The RocksDB instance uses three column families to store different aspects of the Raft state:
/// - **"meta"**: Used by RocksLogStore to store Raft metadata like vote and term information
/// - **"logs"**: Used by RocksLogStore to store the actual Raft log entries with sequential indexing
/// - **"sm_meta"**: Used by RocksStateMachine to store state machine snapshots for recovery
///
/// ## Implementation Details
///
/// The function performs the following initialization steps:
/// 1. **Database Configuration**: Sets up RocksDB options to automatically create missing column families and the database if it doesn't exist
/// 2. **Column Family Setup**: Creates descriptors for the three required column families with default options
/// 3. **Database Opening**: Opens the RocksDB instance with all column families configured
/// 4. **Component Creation**: Instantiates both RocksLogStore and RocksStateMachine with shared database access
/// 5. **State Recovery**: The RocksStateMachine automatically recovers its previous state from any existing snapshot
///
/// ## Error Handling
///
/// **⚠️ Production Warning**: This function uses `.unwrap()` for database operations, which will
/// cause the application to panic if the database cannot be opened. For production use, consider
/// implementing proper error handling and returning a `Result` type.
///
/// ## Usage Example
///
/// ```rust
/// let (log_store, state_machine) = new::<TypeConfig, _>("/path/to/db").await;
/// ```
pub async fn new<C, P: AsRef<Path>>(db_path: P) -> (RocksLogStore<C>, RocksStateMachine)
where
    C: RaftTypeConfig,
{
    // Configure RocksDB options for automatic database and column family creation
    let mut db_opts = Options::default();
    db_opts.create_missing_column_families(true); // Auto-create missing column families
    db_opts.create_if_missing(true); // Create database if it doesn't exist

    // Define column family descriptors for the three storage components
    let meta = ColumnFamilyDescriptor::new("meta", Options::default()); // Raft metadata storage
    let sm_meta = ColumnFamilyDescriptor::new("sm_meta", Options::default()); // State machine snapshots
    let logs = ColumnFamilyDescriptor::new("logs", Options::default()); // Raft log entries

    // Open the RocksDB database with all required column families
    // TODO: Replace .unwrap() with proper error handling for production use
    let db = DB::open_cf_descriptors(&db_opts, db_path, vec![meta, sm_meta, logs]).unwrap();

    // Wrap the database in an Arc for shared ownership between components
    let db = Arc::new(db);

    // Create and return both storage components sharing the same database instance
    (
        RocksLogStore::new(db.clone()),   // Log storage component
        RocksStateMachine::new(db).await, // State machine component (with async recovery)
    )
}
