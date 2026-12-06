//! Decode arbitrary bytes as a handshake hello.
//!
//! The first frame of every connection comes from a peer that has not proven anything
//! yet, so the decoder must reject garbage and never panic. Whatever it accepts as a hello
//! of this protocol must survive a round trip.

#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use raftor_transport::PROTOCOL;
use raftor_transport::decode_hello;
use raftor_transport::encode_hello;

fuzz_target!(|bytes: &[u8]| {
    let Some(hello) = decode_hello(bytes) else {
        return;
    };
    if hello.protocol != PROTOCOL {
        return;
    }

    let again = decode_hello(&encode_hello(&hello)).expect("re-encoded hello decodes");
    assert_eq!(hello, again, "round trip changed the hello");
});
