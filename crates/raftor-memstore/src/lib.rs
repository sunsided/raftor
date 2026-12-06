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
//! - `Arc<Mutex<>>`: Provides thread-safe access to the shared log store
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

#![forbid(unsafe_code)]

mod log_store;

pub use log_store::LogStore;
