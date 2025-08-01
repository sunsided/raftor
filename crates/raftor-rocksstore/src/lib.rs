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
/// The RocksDB instance uses three column families to store different aspects of the Raft state:
/// - "meta": Used by RocksLogStore to store Raft metadata like vote and term information
/// - "logs": Used by RocksLogStore to store the actual Raft log entries
/// - "sm_meta": Used by RocksStateMachine to store state machine snapshots for recovery
pub async fn new<C, P: AsRef<Path>>(db_path: P) -> (RocksLogStore<C>, RocksStateMachine)
where
    C: RaftTypeConfig,
{
    let mut db_opts = Options::default();
    db_opts.create_missing_column_families(true);
    db_opts.create_if_missing(true);

    let meta = ColumnFamilyDescriptor::new("meta", Options::default());
    let sm_meta = ColumnFamilyDescriptor::new("sm_meta", Options::default());
    let logs = ColumnFamilyDescriptor::new("logs", Options::default());

    let db = DB::open_cf_descriptors(&db_opts, db_path, vec![meta, sm_meta, logs]).unwrap();

    let db = Arc::new(db);
    (
        RocksLogStore::new(db.clone()),
        RocksStateMachine::new(db).await,
    )
}
