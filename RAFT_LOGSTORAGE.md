# Raft Log Storage Implementation Guide

This document provides an overview of the log storage implementations in the Raftor project, comparing the in-memory
(memstore) and RocksDB-based (rocksstore) implementations. It's intended to help developers understand the key concepts
and make informed decisions when implementing their own Raft log storage.

## Table of Contents

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

- [Key Concepts](#key-concepts)
  - [Raft Log Storage vs. State Machine](#raft-log-storage-vs-state-machine)
    - [Relationship and Separation of Concerns](#relationship-and-separation-of-concerns)
    - [Implementation in OpenRaft](#implementation-in-openraft)
    - [Implementation in Raftor](#implementation-in-raftor)
  - [Metadata vs. Logs](#metadata-vs-logs)
  - [Core Components](#core-components)
  - [Storage Operations](#storage-operations)
- [Implementation Comparison](#implementation-comparison)
- [Implementation Details](#implementation-details)
  - [Memstore (In-Memory)](#memstore-in-memory)
  - [Rocksstore (RocksDB)](#rocksstore-rocksdb)
- [State Machine Implementation](#state-machine-implementation)
  - [Why State Machines Matter](#why-state-machines-matter)
  - [Implementation Differences](#implementation-differences)
    - [Memstore (In-Memory)](#memstore-in-memory-1)
    - [Rocksstore (RocksDB)](#rocksstore-rocksdb-1)
  - [Implications for Developers](#implications-for-developers)
- [Implementation Highlights for New Users](#implementation-highlights-for-new-users)
- [Conclusion](#conclusion)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

## Key Concepts

### Raft Log Storage vs. State Machine

In a Raft implementation, there are two distinct but complementary components:

1. **Log Storage**: Responsible for storing and managing the Raft log entries, votes, and metadata. It's the persistent
   record of all commands that should be executed.
2. **State Machine**: Responsible for applying log entries to update the application state. It represents the current
   state of the application.

#### Relationship and Separation of Concerns

These components work together in a well-defined relationship:

- **Log Storage** provides the history of commands (what should be done)
- **State Machine** applies those commands to maintain the current state (what has been done)

This separation of concerns is fundamental to the Raft protocol and offers several benefits:

1. **Consistency**: The log serves as the single source of truth for all state changes
2. **Recoverability**: A node can rebuild its state by replaying the log after a crash
3. **Modularity**: Different state machine implementations can be used with the same log storage
4. **Simplicity**: Each component has a clear, focused responsibility

#### Implementation in OpenRaft

The OpenRaft library formalizes this separation by defining distinct interfaces for each component:

1. **RaftLogReader**: Interface for reading log entries and votes
2. **RaftLogStorage**: Interface for all log storage operations including appending, truncating, and purging logs
3. **RaftStateMachine**: Interface for applying log entries to the application state
4. **RaftSnapshotBuilder**: Interface for creating snapshots of the application state

#### Implementation in Raftor

In the Raftor project:

- **Both implementations** (memstore and rocksstore) provide log storage functionality
- **Only the rocksstore implementation** provides a state machine implementation

This difference is significant:

- The **memstore** is suitable for testing and examples where state application isn't needed
- The **rocksstore** provides a complete Raft implementation for production use

A complete Raft-based application requires both components. When using the memstore, you would need to implement your
own state machine to apply the replicated logs to your application state.

### Metadata vs. Logs

In a Raft implementation, there are two types of data that need to be stored:

1. **Metadata**: Information about the Raft protocol state, including:
    - Votes: Records which candidate a node has voted for
    - Last purged log ID: Tracks which logs have been removed during compaction
    - Committed index: Tracks which log entries have been committed

   Metadata is critical for the Raft protocol's operation and must be persisted for correctness.

2. **Logs**: The actual log entries that contain commands to be executed. Logs form the history of all operations that
   should be applied to the state machine.

### Core Components

Both log storage implementations include these core components:

1. **Log Entries**: The actual data being replicated in the Raft cluster
2. **Log State**: Tracks the last purged log ID and the last log ID
3. **Vote**: Records the current vote granted by this node
4. **Committed Index**: Tracks which log entries have been committed

### Storage Operations

Both log storage implementations support these essential operations:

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
| **State Machine**    | Not implemented             | Fully implemented                    |
| **Snapshot Support** | None                        | Full snapshot creation/restoration   |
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

### Why State Machines Matter

In a Raft-based system, the state machine is responsible for:

1. **Applying log entries**: Transforming commands from the log into actual state changes
2. **Maintaining application state**: Keeping track of the current state of the application
3. **Providing snapshots**: Creating point-in-time captures of the state for faster recovery and new node initialization
4. **Supporting queries**: Allowing clients to read the current state of the system

Without a state machine, a Raft implementation can replicate logs but cannot apply them to maintain application state.
This is a critical distinction between a complete Raft implementation and just a log replication mechanism.

### Implementation Differences

#### Memstore (In-Memory)

The memstore implementation **does not include a state machine**. This is by design, as it's intended for:

- **Testing and examples**: Where the focus is on the log replication aspects of Raft
- **Simplified learning**: Allowing developers to understand the core Raft protocol without the complexity of state
  machine implementation
- **Minimal dependencies**: Providing a lightweight implementation with no external storage requirements

In a production system using memstore, you would need to implement your own state machine that consumes the replicated
logs and applies them to your application state.

#### Rocksstore (RocksDB)

The rocksstore implementation includes a complete state machine implementation (`RocksStateMachine`) that:

- Implements `RaftStateMachine` for applying log entries to the application state
- Implements `RaftSnapshotBuilder` for creating snapshots of the current state
- Handles snapshot installation and retrieval for efficient state transfer
- Manages the application state in RocksDB alongside the log storage
- Provides a complete, production-ready Raft implementation

The `RocksStateMachine` implementation demonstrates how to:

1. Process different types of log entries (e.g., membership changes vs. application commands)
2. Maintain consistency between the log and the state machine
3. Create and restore from snapshots for efficient state transfer
4. Handle errors and edge cases in state machine operations

### Implications for Developers

When choosing between these implementations or creating your own:

1. **For production systems**: You'll need both log storage and a state machine implementation
2. **For testing or learning**: The memstore implementation may be sufficient on its own
3. **For custom applications**: You might use the rocksstore's state machine as a reference for implementing your own

The separation of log storage and state machine in the OpenRaft design allows for flexibility in implementation while
ensuring that all necessary components are present for a complete Raft system.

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
