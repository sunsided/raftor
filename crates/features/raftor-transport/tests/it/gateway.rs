//! The gateway protocol: client calls and answers decode to themselves, no bytes make the
//! gateway's decoding panic, and the hellos keep clients and members apart.

use std::time::Duration;

use proptest::prelude::*;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::Uuid;
use raftor_transport::Exchange;
use raftor_transport::TraceContext;
use raftor_transport::gateway::ClientCall;
use raftor_transport::gateway::Gateway;
use raftor_transport::gateway::admit;
use raftor_transport::gateway::offer;

/// Any client call, with up to 256 argument bytes, a whole number of microseconds, and
/// a trace context or none.
fn call() -> impl Strategy<Value = ClientCall> {
    (
        any::<u32>(),
        prop::collection::vec(any::<u8>(), 0..64),
        any::<(u32, u16, u16)>(),
        prop::collection::vec(any::<u8>(), 0..256),
        any::<u64>(),
        prop::option::of(any::<([u8; 16], [u8; 8], u8)>()),
    )
        .prop_map(
            |(type_id, key, (interface, version, method), args, micros, trace)| ClientCall {
                grain: GrainId::new(GrainTypeId(type_id), GrainKey::from_canonical(key)),
                interface: InterfaceId(interface),
                version,
                method: MethodId(method),
                args,
                timeout: Duration::from_micros(micros),
                trace: trace.map(|(trace_id, span_id, flags)| TraceContext {
                    trace_id,
                    span_id,
                    flags,
                }),
            },
        )
}

proptest! {
    /// Every call decodes to itself, under its id.
    #[test]
    fn calls_round_trip(id in any::<u64>(), call in call()) {
        let frame = Gateway::encode_call(id, call.clone()).unwrap();
        prop_assert_eq!(Gateway::decode_call(&frame), Ok((id, call)));
    }

    /// Every answer decodes to itself, under its id.
    #[test]
    fn answers_round_trip(id in any::<u64>(), reply in prop::collection::vec(any::<u8>(), 0..256)) {
        let frame = Gateway::encode_answer(id, reply.clone()).unwrap();
        prop_assert_eq!(Gateway::decode_answer(&frame), Ok((id, reply)));
    }

    /// Decoding a call fails or succeeds, but never panics, on any bytes.
    #[test]
    fn any_bytes_decode_without_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let _call = Gateway::decode_call(&bytes);
        let _answer = Gateway::decode_answer(&bytes);
    }
}

/// An answer is no call, and a call is no answer.
#[test]
fn frames_keep_their_side() {
    let answer = Gateway::encode_answer(1, vec![7]).unwrap();
    assert!(Gateway::decode_call(&answer).is_err());

    let call = ClientCall {
        grain: GrainId::new(GrainTypeId(1), GrainKey::from_canonical(vec![1])),
        interface: InterfaceId(2),
        version: 3,
        method: MethodId(4),
        args: vec![5],
        timeout: Duration::from_secs(1),
        trace: None,
    };
    let frame = Gateway::encode_call(1, call).unwrap();
    assert!(Gateway::decode_answer(&frame).is_err());
}

/// A client's hello admits it, and it learns the Cluster Id.
#[tokio::test]
async fn hellos_admit_a_client() {
    let (mut client, mut gateway) = tokio::io::duplex(1024);
    let cluster = Uuid::from_bytes([7; 16]);

    let (offered, admitted) = tokio::join!(offer(&mut client), admit(&mut gateway, cluster));
    admitted.unwrap();
    assert_eq!(offered.unwrap(), cluster);
}

/// A peer that opens with any other hello, such as a member's, is not admitted.
#[tokio::test]
async fn other_hellos_are_refused() {
    let (mut member, mut gateway) = tokio::io::duplex(1024);
    let hello = raftor_transport::Hello {
        protocol: raftor_transport::PROTOCOL,
        cluster: Uuid::from_bytes([7; 16]),
        node: raftor_domain::control::NodeId(1),
        kind: raftor_transport::TrafficKind::Grain,
        grain_types: std::collections::BTreeSet::new(),
    };
    let frame = raftor_transport::encode_hello(&hello);
    raftor_transport::write_frame(&mut member, &frame)
        .await
        .unwrap();

    let admitted = admit(&mut gateway, Uuid::from_bytes([7; 16])).await;
    assert_eq!(
        admitted.unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
}
