//! Finding seeds: the [`Discovery`] interface and its providers.

use std::io;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::sync::Arc;

use raftor_domain::BoxFuture;

/// Where a node finds its peers when it starts.
pub trait Discovery: Send + Sync {
    /// The addresses (`host:port`) of nodes that may belong to the cluster, without
    /// duplicates. The node's own address may be among them.
    ///
    /// # Errors
    ///
    /// Fails when the provider cannot look them up right now; callers retry.
    fn peers(&self) -> BoxFuture<'_, io::Result<Vec<String>>>;
}

/// A fixed list of seed addresses, from configuration or a static Kubernetes list.
#[derive(Clone, Debug)]
pub struct StaticDiscovery(Vec<String>);

impl StaticDiscovery {
    /// Discovery that always answers `peers`, duplicates removed.
    #[must_use]
    pub fn new(mut peers: Vec<String>) -> Self {
        peers.sort();
        peers.dedup();
        Self(peers)
    }
}

impl Discovery for StaticDiscovery {
    fn peers(&self) -> BoxFuture<'_, io::Result<Vec<String>>> {
        let peers = self.0.clone();
        Box::pin(async move { Ok(peers) })
    }
}

/// Resolves a host name to its addresses.
pub type Resolver =
    Arc<dyn Fn(String) -> BoxFuture<'static, io::Result<Vec<IpAddr>>> + Send + Sync>;

/// Every address a DNS name resolves to, on one port: a Kubernetes headless service lists
/// each ready pod this way.
///
/// The name is configuration, so its answer is trusted: its size is bounded only by what the
/// resolver returns, which for DNS is one message of at most 64 KiB.
#[derive(Clone)]
pub struct DnsDiscovery {
    /// The name to resolve.
    host: String,
    /// The port every peer listens on.
    port: u16,
    /// How the name is resolved.
    resolver: Resolver,
}

impl DnsDiscovery {
    /// Discovery through the operating system's resolver ([`raftor_rt::resolve`]).
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self::with_resolver(host, port, Arc::new(raftor_rt::resolve))
    }

    /// Discovery through `resolver`, for simulations and tests whose hosts the operating
    /// system does not know.
    #[must_use]
    pub fn with_resolver(host: impl Into<String>, port: u16, resolver: Resolver) -> Self {
        Self {
            host: host.into(),
            port,
            resolver,
        }
    }
}

impl Discovery for DnsDiscovery {
    fn peers(&self) -> BoxFuture<'_, io::Result<Vec<String>>> {
        let lookup = (self.resolver)(self.host.clone());
        Box::pin(async move {
            let mut peers: Vec<String> = lookup
                .await?
                .into_iter()
                .map(|ip| SocketAddr::new(ip, self.port).to_string())
                .collect();
            peers.sort();
            peers.dedup();

            Ok(peers)
        })
    }
}
