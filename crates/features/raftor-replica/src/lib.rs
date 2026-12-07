//! Replicated grain storage (issue #130, ADR 0015): the records of a replicated shard live
//! in a Raft group of the shard's replicas.
//!
//! [`Records`] is the group's state machine. It applies committed [`Op`]s, writes and
//! clears of grain records, under the conditional write rule every storage provider shares
//! ([`check_write`](raftor_domain::storage::check_write)), deterministically on every
//! replica, and answers each with its [`Outcome`]. It keeps the records in memory and saves
//! every snapshot to the group's [`SnapshotStore`](raftor_raft_store::SnapshotStore), so a
//! restarted replica rebuilds them from the snapshot and the log.

#![forbid(unsafe_code)]

mod op;
mod records;

pub use crate::op::Op;
pub use crate::op::Outcome;
pub use crate::records::Records;
pub use crate::records::ReplicaConfig;
