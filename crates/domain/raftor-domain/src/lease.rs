//! The node Lease (ADR 0004): whether this node may serve its shards.
//!
//! The control plane holds the lease while it hears from the Raft leader (or, on the
//! leader, from a quorum); the activation feature stops serving and deactivates everything
//! while the lease is lost.

use crate::BoxFuture;

/// Whether this node holds its Lease, and when that changes.
pub trait Lease: Send + Sync {
    /// Whether the lease is held now.
    fn held(&self) -> bool;

    /// Wait until [`Lease::held`] returns `held`; returns at once if it already does.
    fn until(&self, held: bool) -> BoxFuture<'_, ()>;

    /// Note that this node was paused: its clock ran on while it did not run, so the
    /// contacts it saw before may be older than they look (issue #162). The lease is lost
    /// until a contact after this call, and [`Lease::until`] wakes for it. Does nothing by
    /// default.
    fn interrupted(&self) {}
}
