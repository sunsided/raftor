//! Decode arbitrary bytes as a client's call to a gateway.
//!
//! A gateway reads calls from clients that are not members, so the decoder must reject
//! garbage and never panic. Whatever it accepts must survive a round trip.

#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use raftor_transport::Exchange;
use raftor_transport::gateway::Gateway;

fuzz_target!(|bytes: &[u8]| {
    let Ok((id, call)) = Gateway::decode_call(bytes) else {
        return;
    };

    let frame = Gateway::encode_call(id, call.clone()).expect("a decoded call encodes");
    let again = Gateway::decode_call(&frame).expect("re-encoded call decodes");
    assert_eq!((id, call), again, "round trip changed the call");
});
