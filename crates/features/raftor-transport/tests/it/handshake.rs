//! The handshake keeps apart nodes that disagree on the protocol, the cluster or the grain
//! types (E6 AC-2 to AC-4), and agrees otherwise.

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

/// The hello of node `node` in cluster 1; it registers grain types 1 and 2.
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

/// A node with another protocol version is refused on both sides (AC-3).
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

/// A grain type count that does not match the rest of the hello is refused.
#[test]
fn an_impossible_grain_type_count_is_refused() {
    let mut bytes = raftor_transport::encode_hello(&hello(1));
    let types = 2 * 4;
    let count = bytes.len() - types - 4;
    bytes.truncate(count);
    bytes.extend_from_slice(&u32::MAX.to_be_bytes());

    assert_eq!(raftor_transport::decode_hello(&bytes), None);
}

/// The hello of node `node` with no cluster yet, asking for `kind` traffic.
fn fresh(node: u64, kind: TrafficKind) -> Hello {
    Hello {
        cluster: Uuid::nil(),
        kind,
        ..hello(node)
    }
}

/// A fresh node reaches a member over cluster traffic, to ask for the Cluster Id and to
/// join; the member's answer names its cluster.
#[tokio::test]
async fn a_fresh_node_reaches_a_member_for_cluster_traffic() {
    let (near, far) = shake(fresh(1, TrafficKind::Cluster), hello(2)).await;

    assert_eq!(near.unwrap().cluster, Uuid::from_u128(1));
    assert!(far.unwrap().cluster.is_nil());
}

/// A member reaches a fresh node over cluster traffic, as a leader replicates to a new
/// learner before it has applied the bootstrap.
#[tokio::test]
async fn a_member_reaches_a_fresh_node_for_cluster_traffic() {
    let mut leader = hello(1);
    leader.kind = TrafficKind::Cluster;
    let (near, far) = shake(leader, fresh(2, TrafficKind::Cluster)).await;

    let (near, far) = (near.unwrap(), far.unwrap());
    assert!(near.cluster.is_nil());
    assert_eq!(far.cluster, Uuid::from_u128(1));
    assert_eq!(
        (near.kind, far.kind),
        (TrafficKind::Cluster, TrafficKind::Cluster)
    );
}

/// Grain traffic needs both sides in one cluster: a fresh node is refused either way.
#[tokio::test]
async fn grain_traffic_needs_a_member_on_both_sides() {
    let (near, far) = shake(fresh(1, TrafficKind::Grain), hello(2)).await;
    assert!(matches!(near, Err(Refusal::Cluster { .. })), "{near:?}");
    assert!(matches!(far, Err(Refusal::Cluster { .. })), "{far:?}");

    let (near, far) = shake(hello(1), fresh(2, TrafficKind::Grain)).await;
    assert!(matches!(near, Err(Refusal::Cluster { .. })), "{near:?}");
    assert!(matches!(far, Err(Refusal::Cluster { .. })), "{far:?}");
}

/// Members of two clusters stay apart over cluster traffic too.
#[tokio::test]
async fn members_of_two_clusters_stay_apart() {
    let mut ours = hello(1);
    ours.kind = TrafficKind::Cluster;
    let mut theirs = hello(2);
    theirs.cluster = Uuid::from_u128(2);
    let (near, far) = shake(ours, theirs).await;

    assert!(matches!(near, Err(Refusal::Cluster { .. })), "{near:?}");
    assert!(matches!(far, Err(Refusal::Cluster { .. })), "{far:?}");
}
