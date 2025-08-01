# Raft Log Storage Implementation Guide

This document provides an overview of the log storage implementations in the Raftor project, comparing the in-memory
(memstore) and RocksDB-based (rocksstore) implementations. It's intended to help developers understand the key concepts
and make informed decisions when implementing their own Raft log storage.

## Table of Contents

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

- [Key Concepts](#key-concepts)
  - [Raft Log Storage](#raft-log-storage)
  - [Core Components](#core-components)
  - [Storage Operations](#storage-operations)
- [Implementation Comparison](#implementation-comparison)
- [Implementation Details](#implementation-details)
  - [Memstore (In-Memory)](#memstore-in-memory)
  - [Rocksstore (RocksDB)](#rocksstore-rocksdb)
- [State Machine Implementation](#state-machine-implementation)
- [Implementation Highlights for New Users](#implementation-highlights-for-new-users)
- [Conclusion](#conclusion)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

## Key Concepts

### Raft Log Storage

The Raft consensus algorithm requires persistent storage for its log entries and metadata to ensure consistency and
durability across server restarts. The OpenRaft library defines interfaces that any storage implementation must satisfy:

1. **RaftLogReader**: Interface for reading log entries and votes
2. **RaftLogStorage**: Interface for all log storage operations including appending, truncating, and purging logs

### Core Components

Both implementations include these core components:

1. **Log Entries**: The actual data being replicated in the Raft cluster
2. **Log State**: Tracks the last purged log ID and the last log ID
3. **Vote**: Records the current vote granted by this node
4. **Committed Index**: Tracks which log entries have been committed

### Storage Operations

Both implementations support these essential operations:

1. **Append**: Add new log entries to the storage
2. **Truncate**: Remove log entries after a specific index (used for handling inconsistencies)
3. **Purge**: Remove log entries up to a specific index (used for log compaction)
4. **Get Log State**: Retrieve the current state of the log
5. **Save/Read Vote**: Manage the node's voting state
6. **Save/Read Committed**: Track which entries have been committed

## Implementation Comparison

| Feature              | Memstore (In-Memory)        | Rocksstore (RocksDB)                 |
|----------------------|-----------------------------|--------------------------------------|
| **Storage Backend**  | BTreeMap in memory          | RocksDB (persistent)                 |
| **Durability**       | None (data lost on restart) | Full (data persists across restarts) |
| **Performance**      | Very fast (memory-only)     | Slower but still optimized           |
| **Complexity**       | Simple (~200 lines)         | More complex (~300 lines)            |
| **Thread Safety**    | Uses Mutex                  | Uses RocksDB's thread safety         |
| **Serialization**    | Direct in-memory storage    | JSON serialization                   |
| **Metadata Storage** | Stored in struct fields     | Stored in separate column family     |
| **Log Storage**      | Stored in BTreeMap          | Stored in dedicated column family    |
| **WAL Support**      | None                        | Explicit WAL flushing                |
| **Use Case**         | Testing, examples           | Production systems                   |

## Implementation Details

### Memstore (In-Memory)

The memstore implementation is a simple, in-memory storage solution using Rust's standard collections:

```rust
pub struct LogStoreInner<C: RaftTypeConfig> {
    /// The last purged log id.
    last_purged_log_id: Option<LogIdOf<C>>,

    /// The Raft log.
    log: BTreeMap<u64, C::Entry>,

    /// The commit log id.
    committed: Option<LogIdOf<C>>,

    /// The current granted vote.
    vote: Option<VoteOf<C>>,
}
```

Key characteristics:

- Uses a `BTreeMap` to store log entries indexed by log index
- Wraps the inner store with a mutex for thread safety
- Simple implementation with direct in-memory storage
- No persistence - all data is lost when the process terminates

### Rocksstore (RocksDB)

The rocksstore implementation uses RocksDB for persistent storage:

```rust
pub struct RocksLogStore<C>
where
    C: RaftTypeConfig
{
    db: Arc<DB>,
    _p: PhantomData<C>,
}
```

Key characteristics:

- Uses RocksDB with separate column families for logs and metadata
- Implements serialization/deserialization for storing data
- Includes explicit WAL flushing for durability
- Uses a more sophisticated metadata system with a `StoreMeta` trait
- Provides persistence across process restarts

## State Machine Implementation

The rocksstore implementation also includes a state machine implementation (`RocksStateMachine`) that:

- Implements `RaftStateMachine` for applying log entries
- Implements `RaftSnapshotBuilder` for creating snapshots
- Handles snapshot installation and retrieval
- Manages the application state in RocksDB

## Implementation Highlights for New Users

1. **Choose the Right Implementation**:
    - Use memstore for testing, examples, and learning
    - Use rocksstore (or a similar persistent implementation) for production systems

2. **Understand the Interfaces**:
    - `RaftLogReader` and `RaftLogStorage` are the key interfaces to implement
    - Study how both implementations satisfy these interfaces

3. **Consider Durability Requirements**:
    - Ensure WAL flushing for critical operations in production systems
    - Be explicit about which operations need immediate durability

4. **Metadata Management**:
    - Both implementations track votes, committed indices, and purged log IDs
    - The rocksstore implementation uses a more structured approach with the `StoreMeta` trait

5. **Error Handling**:
    - Both implementations use `StorageError` for error reporting
    - The rocksstore implementation has more detailed error handling

6. **Testing**:
    - The rocksstore implementation includes integration with OpenRaft's test suite
    - Consider using similar testing approaches for your implementation

7. **Performance Considerations**:
    - In-memory storage is faster but not durable
    - RocksDB provides a good balance of performance and durability
    - Consider your specific requirements when choosing or implementing storage

## Conclusion

The Raftor project provides two complementary implementations of Raft log storage:

- A simple, in-memory implementation for testing and examples
- A robust, RocksDB-based implementation for production use

When implementing your own storage solution, consider your specific requirements for durability, performance, and
complexity. The implementations provided here can serve as valuable references for understanding how to satisfy the
OpenRaft interfaces.
