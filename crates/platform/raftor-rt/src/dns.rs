//! Name resolution through the operating system's resolver.

use std::io;
use std::net::IpAddr;

use crate::BoxFuture;

/// The addresses `host` resolves to, in the resolver's order.
///
/// Simulations replace this with their own resolver: turmoil hosts are not in the OS's DNS.
///
/// # Errors
///
/// Fails when the resolver does, for example for an unknown name.
pub fn resolve(host: String) -> BoxFuture<'static, io::Result<Vec<IpAddr>>> {
    Box::pin(async move {
        let addrs = tokio::net::lookup_host((host.as_str(), 0)).await?;

        Ok(addrs.map(|addr| addr.ip()).collect())
    })
}

#[cfg(test)]
mod tests {
    //! The resolver answers for `localhost`, which every host defines.

    use super::*;

    /// `localhost` resolves to a loopback address.
    #[tokio::test]
    async fn localhost_resolves_to_loopback() {
        let ips = resolve("localhost".to_owned()).await.unwrap();

        assert!(ips.iter().any(IpAddr::is_loopback), "{ips:?}");
    }
}
