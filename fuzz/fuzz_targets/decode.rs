//! Decode arbitrary bytes as a message that uses every field kind the codec supports.
//!
//! The decoder reads wire input from other nodes, so it must reject garbage with a
//! [`DecodeError`](raftor_codec::DecodeError) and never panic. Whatever it
//! accepts must survive a round trip: encoding the decoded value and decoding that again
//! gives the same value.

#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use raftor_codec::Message as _;

/// A nested message, to reach the length-delimited path.
#[derive(Clone, Debug, Default, PartialEq, raftor::Message)]
struct Inner {
    /// A string field.
    #[id(1)]
    label: String,
    /// A zigzag-encoded field.
    #[id(2)]
    delta: i32,
}

/// An enum of unit variants, nested in [`Kind`].
#[derive(Clone, Debug, PartialEq, raftor::Message)]
enum Leaf {
    /// A unit variant.
    #[id(1)]
    Red,
    /// Another unit variant.
    #[id(2)]
    Green,
}

/// An enum with a unit variant and a struct variant that holds a message and an enum.
#[derive(Clone, Debug, PartialEq, raftor::Message)]
enum Kind {
    /// A unit variant.
    #[id(1)]
    Empty,
    /// A struct variant.
    #[id(2)]
    Full {
        /// A nested message.
        #[id(1)]
        inner: Inner,
        /// A nested enum.
        #[id(2)]
        leaf: Option<Leaf>,
    },
}

/// One field of every kind: varints, zigzag, strings, optional, repeated, nested and enums.
#[derive(Clone, Debug, Default, PartialEq, raftor::Message)]
struct Everything {
    /// A boolean.
    #[id(1)]
    flag: bool,
    /// A narrow unsigned varint, to hit range checks.
    #[id(2)]
    small: u8,
    /// A wide unsigned varint.
    #[id(3)]
    count: u64,
    /// A wide signed varint.
    #[id(4)]
    signed: i64,
    /// A string.
    #[id(5)]
    name: String,
    /// An optional field.
    #[id(6)]
    maybe: Option<u32>,
    /// A repeated field.
    #[id(7)]
    list: Vec<i16>,
    /// A nested message.
    #[id(8)]
    inner: Inner,
    /// Repeated nested messages.
    #[id(9)]
    inners: Vec<Inner>,
    /// An optional enum.
    #[id(10)]
    kind: Option<Kind>,
    /// Repeated enums.
    #[id(11)]
    kinds: Vec<Kind>,
}

fuzz_target!(|bytes: &[u8]| {
    let Ok(decoded) = Everything::decode(bytes) else {
        return;
    };
    let again = Everything::decode(&decoded.encode()).expect("re-encoded value decodes");

    assert_eq!(decoded, again, "round trip changed the value");
});
