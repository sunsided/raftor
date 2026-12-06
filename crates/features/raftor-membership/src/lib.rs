//! Cluster membership (ADR 0010): who a node is, and where its peers are.
//!
//! - [`identity`]: a node's [`NodeId`], generated on its first start and kept in its data
//!   directory, so that a restart keeps it and a fresh disk makes a new node.
//! - [`Discovery`]: where to find seeds, from a static list ([`StaticDiscovery`]) or a DNS
//!   name ([`DnsDiscovery`]), which covers Kubernetes headless services.
//! - [`join_or_bootstrap`]: at startup, join the cluster a peer reports through a
//!   [`PeerClient`], or found one on the designated bootstrap node.
//!
//! [`NodeId`]: raftor_domain::control::NodeId

#![forbid(unsafe_code)]

mod discovery;
pub mod identity;
mod join;

pub use crate::discovery::Discovery;
pub use crate::discovery::DnsDiscovery;
pub use crate::discovery::Resolver;
pub use crate::discovery::StaticDiscovery;
pub use crate::join::FIRST_BACKOFF;
pub use crate::join::MAX_BACKOFF;
pub use crate::join::PeerClient;
pub use crate::join::Startup;
pub use crate::join::join_or_bootstrap;
