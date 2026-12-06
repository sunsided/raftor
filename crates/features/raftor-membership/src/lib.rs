//! Cluster membership (ADR 0010): who a node is, and where its peers are.
//!
//! - [`identity`]: a node's [`NodeId`], generated on its first start and kept in its data
//!   directory, so that a restart keeps it and a fresh disk makes a new node.
//! - [`Discovery`]: where to find seeds, from a static list ([`StaticDiscovery`]) or a DNS
//!   name ([`DnsDiscovery`]), which covers Kubernetes headless services.
//!
//! [`NodeId`]: raftor_domain::control::NodeId

#![forbid(unsafe_code)]

mod discovery;
pub mod identity;

pub use crate::discovery::Discovery;
pub use crate::discovery::DnsDiscovery;
pub use crate::discovery::Resolver;
pub use crate::discovery::StaticDiscovery;
