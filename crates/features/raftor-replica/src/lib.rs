//! Replicated grain storage (issue #130, ADR 0015): the records of a replicated shard live
//! in a Raft group of the shard's replicas.
//!
//! [`Records`] is the group's state machine. It applies committed [`Op`]s, writes and
//! clears of grain records, under the conditional write rule every storage provider shares
//! ([`check_write`](raftor_domain::storage::check_write)), deterministically on every
//! replica, and answers each with its [`Outcome`]. It keeps the records in memory and saves
//! every snapshot to the group's [`SnapshotStore`](raftor_raft_store::SnapshotStore), so a
//! restarted replica rebuilds them from the snapshot and the log.
//!
//! [`Groups`] runs a node's groups and serves the records of the replicated shards it owns
//! as a [`GrainStorage`](raftor_domain::storage::GrainStorage). Groups reach each other
//! through a [`Transport`]; the node passes what arrives to [`Groups::handle`]. [`Tiered`]
//! keeps the records of the replicated grain types there and every other type's elsewhere.

#![forbid(unsafe_code)]

mod host;
mod network;
mod op;
mod records;
mod rpc;
mod tiered;

pub use crate::host::DEFAULT_LIMIT;
pub use crate::host::Groups;
pub use crate::network::Transport;
pub use crate::op::Op;
pub use crate::op::Outcome;
pub use crate::records::Records;
pub use crate::records::ReplicaConfig;
pub use crate::rpc::GroupReply;
pub use crate::rpc::GroupRequest;
pub use crate::tiered::Tiered;
