//! Raftor's domain: pure rules without I/O (ADR 0011).
//!
//! - [`id`]: Grain Ids and the typed construction of Grain Keys.
//! - [`error`]: [`CallError`], what every grain call can fail with.
//! - [`turn`]: turn kinds, admission with writer preference, and the deadlock rule.
//! - [`storage`]: the [`GrainStorage`] contract with epoch-fenced conditional writes.
//! - [`multiaddr`]: text forms of nodes, shards and grains as multiaddrs.
//! - [`quarantine`]: when a grain that keeps failing to activate is refused.
//!
//! Feature crates collaborate only through the traits defined here.

#![forbid(unsafe_code)]

pub mod control;
pub mod error;
pub mod id;
pub mod lease;
pub mod multiaddr;
pub mod quarantine;
pub mod reminder;
pub mod remote;
pub mod storage;
pub mod turn;

use std::future::Future;
use std::pin::Pin;

pub use crate::error::CallError;
pub use crate::id::GrainId;
pub use crate::id::GrainKey;
pub use crate::id::GrainTypeId;
pub use crate::id::InterfaceId;
pub use crate::id::MethodId;
pub use crate::id::Uuid;
pub use crate::storage::Epoch;
pub use crate::storage::Etag;
pub use crate::storage::GrainStorage;
pub use crate::storage::StorageError;
pub use crate::turn::CallChain;
pub use crate::turn::TurnKind;

/// A heap-allocated, sendable future, as returned by the domain's async traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
