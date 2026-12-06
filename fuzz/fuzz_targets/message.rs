//! Decode arbitrary bytes as a transport message.
//!
//! The decoder reads frames from other nodes, so it must reject garbage with a
//! [`DecodeError`](raftor_transport::DecodeError) and never panic, and a length field must
//! not drive work past what the input holds. Whatever it accepts must survive a round
//! trip: encoding the decoded message and decoding that again gives the same message.

#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use raftor_transport::Message;

fuzz_target!(|bytes: &[u8]| {
    let Ok(decoded) = Message::decode(bytes) else {
        return;
    };
    let encoded = decoded.encode().expect("a decoded message encodes");
    let again = Message::decode(&encoded).expect("re-encoded message decodes");

    assert_eq!(decoded, again, "round trip changed the message");
});
