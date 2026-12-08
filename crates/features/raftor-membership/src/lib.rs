//! Cluster membership (ADR 0010): who a node is, and where its peers are.
//!
//! - [`identity`]: a node's [`NodeId`], generated on its first start and kept in its data
//!   directory, so that a restart keeps it and a fresh disk makes a new node.
//! - [`Discovery`]: where to find seeds, from a static list ([`StaticDiscovery`]) or a DNS
//!   name ([`DnsDiscovery`]), which covers Kubernetes headless services.
//! - [`join_or_bootstrap`]: at startup, join the cluster a peer reports through a
//!   [`PeerClient`], or found one on the designated bootstrap node.
//! - [`maintain()`]: on the leader, declare silent nodes dead and keep the configured number
//!   of voters.
//!
//! [`NodeId`]: raftor_domain::control::NodeId

#![forbid(unsafe_code)]

mod announce;
mod discovery;
pub mod identity;
mod join;
mod leave;
mod maintain;

pub use crate::announce::Statement;
pub use crate::announce::announce;
pub use crate::discovery::Discovery;
pub use crate::discovery::DnsDiscovery;
pub use crate::discovery::Resolver;
pub use crate::discovery::StaticDiscovery;
pub use crate::join::FIRST_BACKOFF;
pub use crate::join::MAX_BACKOFF;
pub use crate::join::PeerClient;
pub use crate::join::Startup;
pub use crate::join::join_or_bootstrap;
pub use crate::leave::LEAVE_TICK;
pub use crate::leave::leave;
pub use crate::maintain::DEAD_AFTER;
pub use crate::maintain::Plan;
pub use crate::maintain::TICK;
pub use crate::maintain::maintain;
pub use crate::maintain::plan;
