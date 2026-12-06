//! Decode arbitrary bytes as what another node sends for a grain call: a reply, a
//! [`CallError`], and call arguments.
//!
//! Each decoder must reject garbage without panicking. Whatever it accepts must survive a
//! round trip: encoding the decoded value and decoding that again gives the same value.

#![no_main]
#![forbid(unsafe_code)]

use std::convert::Infallible;

use libfuzzer_sys::fuzz_target;
use raftor::__private::wire;
use raftor::CallError;
use raftor_codec::Value;

/// A method's own error, as an enum with a unit and a struct variant.
#[derive(Clone, Debug, PartialEq, raftor::Message)]
enum Failure {
    /// A unit variant.
    #[id(1)]
    Refused,
    /// A struct variant.
    #[id(2)]
    Short {
        /// A scalar field.
        #[id(1)]
        balance: u64,
    },
}

/// Decode `data` as a reply of a method returning `T` or failing with `E`, and check that
/// the result survives being sent back.
fn reply<T, E>(data: &[u8])
where
    T: Value + PartialEq + std::fmt::Debug,
    E: Value + PartialEq + std::fmt::Debug,
{
    let decoded = wire::decode_reply::<T, E>(data);
    let again = wire::decode_reply::<T, E>(&wire::encode_reply(&decoded));
    assert_eq!(again, decoded);
}

/// Decode `data` as a `CallError<Failure>` value and round-trip what it accepts.
fn call_error(data: &[u8]) {
    let mut input = data;
    if let Ok(error) = CallError::<Failure>::decode_value(&mut input) {
        let mut buf = Vec::new();
        error.encode_value(&mut buf);
        assert_eq!(
            CallError::<Failure>::decode_value(&mut buf.as_slice()),
            Ok(error)
        );
    }
}

/// Decode `data` as the arguments of a method taking a number and a string, and
/// round-trip what it accepts.
fn args(data: &[u8]) {
    let (mut amount, mut label) = (None::<u64>, None::<String>);
    let decoded = wire::decode_args(data, |id, wire, input| match id {
        1 => wire::merge_arg(&mut amount, id, wire, input),
        2 => wire::merge_arg(&mut label, id, wire, input),
        _ => Ok(false),
    });
    let (Ok(()), Some(amount), Some(label)) = (decoded, amount, label) else {
        return;
    };

    let mut buf = Vec::new();
    wire::encode_arg(&amount, 0, &mut buf);
    wire::encode_arg(&label, 1, &mut buf);
    let (mut amount_again, mut label_again) = (None::<u64>, None::<String>);
    wire::decode_args(&buf, |id, wire, input| match id {
        1 => wire::merge_arg(&mut amount_again, id, wire, input),
        2 => wire::merge_arg(&mut label_again, id, wire, input),
        _ => Ok(false),
    })
    .expect("re-encoded arguments decode");
    assert_eq!((amount_again, label_again), (Some(amount), Some(label)));
}

fuzz_target!(|data: &[u8]| {
    reply::<u64, Failure>(data);
    reply::<String, Infallible>(data);
    reply::<(), Infallible>(data);
    call_error(data);
    args(data);
});
