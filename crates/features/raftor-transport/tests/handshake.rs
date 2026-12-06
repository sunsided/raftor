//! The handshake keeps apart nodes that disagree on the protocol, the cluster or the grain
//! types (E6 AC-2 to AC-4), and agrees otherwise.

#[cfg(test)]
mod handshake {
    //! A `cfg(test)` module, so helpers may unwrap.

    use std::collections::BTreeSet;

    use raftor_domain::GrainTypeId;
    use raftor_domain::Uuid;
    use raftor_domain::control::NodeId;
    use raftor_transport::Hello;
    use raftor_transport::PROTOCOL;
    use raftor_transport::Refusal;
    use raftor_transport::TrafficKind;
    use raftor_transport::accept;
    use raftor_transport::initiate;

    /// The hello of node `node` in cluster 1, registering grain types 1 and 2.
    fn hello(node: u64) -> Hello {
        Hello {
            protocol: PROTOCOL,
            cluster: Uuid::from_u128(1),
            node: NodeId(node),
            kind: TrafficKind::Grain,
            grain_types: BTreeSet::from([GrainTypeId(1), GrainTypeId(2)]),
        }
    }

    /// Run the handshake between `initiator` and `acceptor` over an in-memory stream; both
    /// sides' results.
    async fn shake(
        initiator: Hello,
        acceptor: Hello,
    ) -> (Result<Hello, Refusal>, Result<Hello, Refusal>) {
        let (mut near, mut far) = tokio::io::duplex(4096);
        tokio::join!(initiate(&mut near, &initiator), accept(&mut far, &acceptor))
    }

    /// Nodes that agree learn each other's hello; the acceptor answers for the kind asked.
    #[tokio::test]
    async fn agreeing_nodes_connect() {
        let mut initiator = hello(1);
        initiator.kind = TrafficKind::Cluster;
        let (near, far) = shake(initiator.clone(), hello(2)).await;

        let seen_by_initiator = near.unwrap();
        assert_eq!(seen_by_initiator.node, NodeId(2));
        assert_eq!(seen_by_initiator.kind, TrafficKind::Cluster);
        assert_eq!(far.unwrap(), initiator);
    }

    /// A node of another cluster is refused on both sides (AC-2).
    #[tokio::test]
    async fn another_cluster_is_refused() {
        let mut stranger = hello(1);
        stranger.cluster = Uuid::from_u128(2);
        let (near, far) = shake(stranger, hello(2)).await;

        assert!(matches!(near, Err(Refusal::Cluster { .. })), "{near:?}");
        assert!(matches!(far, Err(Refusal::Cluster { .. })), "{far:?}");
    }

    /// A node speaking another protocol version is refused on both sides (AC-3).
    #[tokio::test]
    async fn another_protocol_is_refused() {
        let mut newer = hello(1);
        newer.protocol = PROTOCOL + 1;
        let (near, far) = shake(newer, hello(2)).await;

        assert!(
            matches!(far, Err(Refusal::Protocol { theirs }) if theirs == PROTOCOL + 1),
            "{far:?}"
        );
        assert!(
            matches!(near, Err(Refusal::Protocol { theirs }) if theirs == PROTOCOL),
            "{near:?}"
        );
    }

    /// A node with other grain types is refused on both sides, naming the difference
    /// (AC-4).
    #[tokio::test]
    async fn other_grain_types_are_refused() {
        let mut other = hello(1);
        other.grain_types = BTreeSet::from([GrainTypeId(1), GrainTypeId(3)]);
        let (near, far) = shake(other, hello(2)).await;

        let Err(Refusal::GrainTypes {
            missing_there,
            missing_here,
        }) = far
        else {
            panic!("{far:?}");
        };
        assert_eq!(missing_there, BTreeSet::from([GrainTypeId(2)]));
        assert_eq!(missing_here, BTreeSet::from([GrainTypeId(3)]));
        assert!(matches!(near, Err(Refusal::GrainTypes { .. })), "{near:?}");
    }

    /// Bytes that are no Raftor hello end the handshake.
    #[tokio::test]
    async fn garbage_is_refused() {
        let (mut near, mut far) = tokio::io::duplex(4096);
        raftor_transport::write_frame(&mut near, b"GET / HTTP/1.1")
            .await
            .unwrap();
        let far = accept(&mut far, &hello(2)).await;
        assert!(matches!(far, Err(Refusal::Malformed)), "{far:?}");
    }
}
