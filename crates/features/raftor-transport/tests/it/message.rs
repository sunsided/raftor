//! Messages survive encoding: every call and answer decodes to itself, and no input makes
//! decoding panic.

use std::time::Duration;

use proptest::prelude::*;
use raftor_domain::CallChain;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Op;
use raftor_domain::remote::RemoteCall;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_transport::Message;
use raftor_transport::TraceContext;

/// Any grain, with a key of up to 64 canonical bytes.
fn grain() -> impl Strategy<Value = GrainId> {
    (any::<u32>(), prop::collection::vec(any::<u8>(), 0..64)).prop_map(|(type_id, key)| {
        GrainId::new(GrainTypeId(type_id), GrainKey::from_canonical(key))
    })
}

/// Any request: a call of up to 256 argument bytes and a chain of up to four grains.
fn request() -> impl Strategy<Value = Request> {
    let call = (
        grain(),
        any::<(u32, u16, u16)>(),
        prop::collection::vec(any::<u8>(), 0..256),
        prop::collection::vec(grain(), 0..4),
        prop::option::of(any::<u64>()),
    )
        .prop_map(
            |(grain, (interface, version, method), args, chain, micros)| RemoteCall {
                grain,
                interface: InterfaceId(interface),
                version,
                method: MethodId(method),
                args,
                chain: chain.into_iter().collect::<CallChain>(),
                timeout: micros.map(Duration::from_micros),
            },
        );

    let route = (
        any::<u64>(),
        any::<u64>(),
        any::<u64>(),
        any::<u64>(),
        any::<bool>(),
    );
    (call, route, any::<u64>(), op()).prop_map(
        |(call, (shard, epoch, table_version, from, granted), generation, op)| Request {
            call,
            shard,
            epoch: Epoch(epoch),
            table_version,
            from: NodeId(from),
            granted,
            generation,
            op,
        },
    )
}

/// Any request op.
fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        Just(Op::Call),
        any::<u64>().prop_map(|to| Op::Migrate { to: NodeId(to) }),
        Just(Op::Release),
        Just(Op::Adopt),
        Just(Op::Idle),
        Just(Op::Forget),
    ]
}

/// Any trace context.
fn trace() -> impl Strategy<Value = TraceContext> {
    (any::<[u8; 16]>(), any::<[u8; 8]>(), any::<u8>()).prop_map(|(trace_id, span_id, flags)| {
        TraceContext {
            trace_id,
            span_id,
            flags,
        }
    })
}

/// Any answer.
fn response() -> impl Strategy<Value = Response> {
    prop_oneof![
        prop::collection::vec(any::<u8>(), 0..256).prop_map(Response::Reply),
        any::<u64>().prop_map(|table_version| Response::Stale { table_version }),
        any::<u64>().prop_map(|to| Response::Moving { to: NodeId(to) }),
        any::<(u64, u64)>().prop_map(|(node, generation)| Response::Placed {
            node: NodeId(node),
            generation,
        }),
    ]
}

/// Any message.
fn message() -> impl Strategy<Value = Message> {
    prop_oneof![
        (any::<u64>(), request(), prop::option::of(trace()))
            .prop_map(|(id, request, trace)| Message::Call { id, request, trace }),
        (any::<u64>(), response()).prop_map(|(id, response)| Message::Answer { id, response }),
    ]
}

proptest! {
    /// Every message decodes to itself.
    #[test]
    fn messages_round_trip(message in message()) {
        let bytes = message.encode().unwrap();
        prop_assert_eq!(Message::decode(&bytes), Ok(message));
    }

    /// Decoding fails or succeeds, but never panics, on any bytes.
    #[test]
    fn any_bytes_decode_without_panic(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let _decoded = Message::decode(&bytes);
    }

    /// A call cut short anywhere before its arguments fails to decode.
    #[test]
    fn truncated_calls_fail(id in any::<u64>(), request in request()) {
        let args = request.call.args.len();
        let bytes = Message::Call { id, request, trace: None }.encode().unwrap();
        let header = bytes.len().saturating_sub(args);
        for cut in 0..header {
            prop_assert!(Message::decode(&bytes[..cut]).is_err(), "cut at {}", cut);
        }
    }
}

/// A call-chain count larger than the remaining bytes allow is refused before any grain
/// is decoded.
#[test]
fn an_impossible_chain_count_is_refused() {
    let request = Request {
        call: RemoteCall {
            grain: GrainId::new(GrainTypeId(1), GrainKey::from_canonical(Vec::new())),
            interface: InterfaceId(1),
            version: 1,
            method: MethodId(1),
            args: Vec::new(),
            chain: CallChain::root(),
            timeout: None,
        },
        shard: 0,
        epoch: Epoch(0),
        table_version: 0,
        from: NodeId(2),
        granted: false,
        generation: 0,
        op: raftor_domain::remote::Op::Call,
    };
    let mut bytes = Message::Call {
        id: 0,
        request,
        trace: None,
    }
    .encode()
    .unwrap();
    // The chain count is the last field: no deadline, no trace, no arguments follow.
    let count = bytes.len() - 2;
    bytes[count..].copy_from_slice(&u16::MAX.to_be_bytes());

    assert_eq!(
        Message::decode(&bytes),
        Err(raftor_transport::DecodeError::Truncated)
    );
}

/// At the boundary: a count whose smallest grains just fit the remaining bytes is decoded
/// grain by grain, and one more is refused before any grain is read.
#[test]
fn a_chain_count_at_the_bound() {
    let empty = GrainId::new(GrainTypeId(7), GrainKey::from_canonical(Vec::new()));
    let request = Request {
        call: RemoteCall {
            grain: empty.clone(),
            interface: InterfaceId(1),
            version: 1,
            method: MethodId(1),
            args: Vec::new(),
            chain: [empty.clone(), empty.clone()]
                .into_iter()
                .collect::<CallChain>(),
            timeout: None,
        },
        shard: 0,
        epoch: Epoch(0),
        table_version: 0,
        from: NodeId(2),
        granted: false,
        generation: 0,
        op: raftor_domain::remote::Op::Call,
    };
    let bytes = Message::Call {
        id: 0,
        request,
        trace: None,
    }
    .encode()
    .unwrap();
    assert!(Message::decode(&bytes).is_ok());

    // Two empty grains take 12 bytes; count 3 needs 18.
    let count = bytes.len() - 12 - 2;
    let mut over = bytes.clone();
    over[count..count + 2].copy_from_slice(&3u16.to_be_bytes());
    assert_eq!(
        Message::decode(&over),
        Err(raftor_transport::DecodeError::Truncated)
    );
}
