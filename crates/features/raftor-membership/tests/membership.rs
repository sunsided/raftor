//! Node identity survives restarts, and both Discovery providers list their peers.

#[cfg(test)]
mod membership {
    //! A `cfg(test)` module, so helpers may unwrap.

    use std::io;
    use std::net::IpAddr;
    use std::net::Ipv4Addr;
    use std::sync::Arc;

    use raftor_membership::Discovery;
    use raftor_membership::DnsDiscovery;
    use raftor_membership::StaticDiscovery;
    use raftor_membership::identity;
    use raftor_rt::SimRuntime;

    /// A restart keeps the id; an empty data directory gets a new one.
    #[tokio::test]
    async fn node_id_survives_restart() {
        let disk = tempfile::tempdir().unwrap();
        let dir = disk.path().join("data");

        let first = identity::load_or_create(&dir, &SimRuntime::new(1)).unwrap();
        let again = identity::load_or_create(&dir, &SimRuntime::new(2)).unwrap();
        let other_disk = tempfile::tempdir().unwrap();
        let fresh = identity::load_or_create(other_disk.path(), &SimRuntime::new(2)).unwrap();

        assert_eq!(again, first, "a restart keeps the node id");
        assert_ne!(fresh, first, "a fresh disk makes a new node");
        assert_ne!(first.0, 0);
    }

    /// An unreadable id stops the node instead of replacing it.
    #[tokio::test]
    async fn corrupt_node_id_is_an_error() {
        let disk = tempfile::tempdir().unwrap();
        std::fs::write(disk.path().join(identity::NODE_ID_FILE), "not a number\n").unwrap();

        let error = identity::load_or_create(disk.path(), &SimRuntime::new(1)).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    /// A static list answers itself, without duplicates.
    #[tokio::test]
    async fn static_discovery_lists_its_peers() {
        let discovery =
            StaticDiscovery::new(vec!["b:9000".into(), "a:9000".into(), "b:9000".into()]);

        assert_eq!(discovery.peers().await.unwrap(), ["a:9000", "b:9000"]);
    }

    /// DNS discovery lists every resolved address on the configured port.
    #[tokio::test]
    async fn dns_discovery_lists_resolved_addresses() {
        let resolver: raftor_membership::Resolver = Arc::new(|host: String| {
            Box::pin(async move {
                assert_eq!(host, "raftor.default.svc");
                let ips = [2, 1, 2].map(|last| IpAddr::V4(Ipv4Addr::new(10, 0, 0, last)));
                Ok(ips.to_vec())
            })
        });
        let discovery = DnsDiscovery::with_resolver("raftor.default.svc", 9000, resolver);

        assert_eq!(
            discovery.peers().await.unwrap(),
            ["10.0.0.1:9000", "10.0.0.2:9000"]
        );
    }

    /// Named DNS discovery lists each address under the name it resolved, for the TLS
    /// check.
    #[tokio::test]
    async fn named_dns_discovery_keeps_the_name() {
        let resolver: raftor_membership::Resolver = Arc::new(|_host: String| {
            Box::pin(async { Ok(vec![IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))]) })
        });
        let discovery = DnsDiscovery::with_resolver("raftor.default.svc", 9000, resolver).named();

        assert_eq!(
            discovery.peers().await.unwrap(),
            ["raftor.default.svc@10.0.0.1:9000"]
        );
    }

    /// DNS discovery through the operating system finds `localhost`.
    #[tokio::test]
    async fn dns_discovery_resolves_localhost() {
        let peers = DnsDiscovery::new("localhost", 9000).peers().await.unwrap();

        assert_ne!(peers, Vec::<String>::new());
        assert!(
            peers.iter().all(|peer| peer.ends_with(":9000")),
            "{peers:?}"
        );
    }
}
