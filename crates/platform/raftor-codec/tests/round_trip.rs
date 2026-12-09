//! Round trips and schema evolution between message versions.

use proptest::prelude::*;
use raftor_codec::DecodeError;
use raftor_codec::Field;
use raftor_codec::MAX_REPEATED;
use raftor_codec::Message;
use raftor_codec::Wire;

/// Implement [`Message`] by hand the way `#[derive(raftor::Message)]` does.
macro_rules! message {
    ($name:ident { $($field:ident: $ty:ty = $id:literal),* $(,)? }) => {
        #[doc = concat!("Test message `", stringify!($name), "`.")]
        #[derive(Clone, Debug, Default, PartialEq)]
        struct $name {
            $(
                #[doc = concat!("Field ", stringify!($id), ".")]
                $field: $ty,
            )*
        }

        impl Message for $name {
            fn encode_fields(&self, buf: &mut Vec<u8>) {
                $(self.$field.encode_field($id, buf);)*
            }

            fn merge_field(
                &mut self,
                id: u32,
                wire: Wire,
                input: &mut &[u8],
            ) -> Result<bool, DecodeError> {
                match id {
                    $($id => self.$field.merge(id, wire, input).map(|()| true),)*
                    _ => Ok(false),
                }
            }
        }
    };
}

message!(Inner {
    label: String = 1,
    delta: i32 = 2
});

message!(Everything {
    flag: bool = 1,
    small: u8 = 2,
    count: u64 = 3,
    signed: i64 = 4,
    name: String = 5,
    maybe: Option<u32> = 6,
    list: Vec<i16> = 7,
    inner: Inner = 8,
    inners: Vec<Inner> = 9,
});

message!(V1 { balance: u64 = 1 });

message!(V2 { balance: u64 = 1, owner: String = 2, history: Vec<u64> = 3 });

/// Any [`Inner`] value.
fn inner() -> impl Strategy<Value = Inner> {
    (".{0,8}", any::<i32>()).prop_map(|(label, delta)| Inner { label, delta })
}

/// Any [`Everything`] value.
fn everything() -> impl Strategy<Value = Everything> {
    (
        (any::<bool>(), any::<u8>(), any::<u64>(), any::<i64>()),
        (
            ".{0,16}",
            any::<Option<u32>>(),
            prop::collection::vec(any::<i16>(), 0..8),
        ),
        (inner(), prop::collection::vec(inner(), 0..4)),
    )
        .prop_map(
            |((flag, small, count, signed), (name, maybe, list), (inner, inners))| Everything {
                flag,
                small,
                count,
                signed,
                name,
                maybe,
                list,
                inner,
                inners,
            },
        )
}

proptest! {
    /// Every value decodes to itself.
    #[test]
    fn every_message_round_trips(message in everything()) {
        prop_assert_eq!(Everything::decode(&message.encode()), Ok(message));
    }

    /// An old reader decodes new data, keeping the fields it knows.
    #[test]
    fn old_reader_skips_new_fields(
        balance in any::<u64>(),
        owner in ".{0,16}",
        history in prop::collection::vec(any::<u64>(), 0..8),
    ) {
        let new = V2 { balance, owner, history };

        prop_assert_eq!(V1::decode(&new.encode()), Ok(V1 { balance }));
    }

    /// A new reader decodes old data, defaulting the fields that did not exist yet.
    #[test]
    fn new_reader_defaults_missing_fields(balance in any::<u64>()) {
        let old = V1 { balance };

        prop_assert_eq!(V2::decode(&old.encode()), Ok(V2 { balance, ..V2::default() }));
    }

    /// Arbitrary bytes never panic the decoder.
    #[test]
    fn garbage_does_not_panic(bytes in prop::collection::vec(any::<u8>(), 0..64)) {
        drop(Everything::decode(&bytes));
    }
}

/// Defaults are left out entirely, so an all-default message is empty.
#[test]
fn defaults_encode_to_nothing() {
    assert_eq!(Everything::default().encode(), Vec::<u8>::new());
}

/// A known field with the wrong wire type is an error, not silent garbage.
#[test]
fn wire_mismatch_is_rejected() {
    let bytes = V2 {
        owner: "x".into(),
        ..V2::default()
    }
    .encode();

    // Field 2 is a string in V2; read it as `u64` under the same id.
    message!(Clash { owner: u64 = 2 });

    assert_eq!(
        Clash::decode(&bytes),
        Err(DecodeError::WireMismatch { id: 2 })
    );
}

/// Bytes encode as one length-delimited value, not as a repeated `u8`.
#[test]
fn bytes_round_trip_as_one_value() {
    use raftor_codec::Bytes;
    use raftor_codec::Value as _;

    let bytes = Bytes(vec![0, 1, 255, 7]);
    let mut buf = Vec::new();
    bytes.encode_value(&mut buf);
    assert_eq!(buf, [4, 0, 1, 255, 7], "a length, then the bytes");
    assert_eq!(Bytes::decode_value(&mut buf.as_slice()), Ok(bytes));
    assert!(Bytes::default().is_default(), "empty bytes are left out");
}

/// A repeated field past [`MAX_REPEATED`] elements is refused, so two bytes of input per
/// element cannot grow into an allocation many times the frame's size.
#[test]
fn a_repeated_field_past_its_limit_is_refused() {
    message!(Many { items: Vec<u64> = 3 });

    let at_limit = Many {
        items: vec![1; MAX_REPEATED],
    };
    assert_eq!(Many::decode(&at_limit.encode()), Ok(at_limit.clone()));

    let mut past = at_limit;
    past.items.push(1);
    assert_eq!(
        Many::decode(&past.encode()),
        Err(DecodeError::TooManyElements(3))
    );
}
