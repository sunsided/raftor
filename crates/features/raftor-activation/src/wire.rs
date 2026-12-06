//! Calls and replies as bytes, for calls between nodes (ROADMAP step 4).
//!
//! A call's arguments are a message: argument `i` is field `i + 1`, always written, so a
//! default value is told apart from a missing one. The generated `Grain::encode_call` writes
//! them, and `Grain::call_encoded` reads them back on the receiving node and runs the call.
//!
//! A reply is a message with exactly one of two fields: 1 holds the method's result, 2 its
//! [`CallError`], encoded as an enum value. Other field ids are skipped, so later versions
//! can add fields.

use std::convert::Infallible;

use raftor_codec::DecodeError;
use raftor_codec::Field;
use raftor_codec::Value;
use raftor_codec::Wire;
use raftor_codec::encode_always;
use raftor_codec::for_each_field;
use raftor_domain::CallError;
use raftor_domain::MethodId;

use crate::Replier;

/// Finishes a call from the reply's bytes.
pub type Complete = Box<dyn FnOnce(&[u8]) + Send>;

/// A call encoded for another node, and how to finish it when the reply comes back.
pub struct EncodedCall {
    /// The method called.
    pub method: MethodId,
    /// Its arguments, encoded.
    pub args: Vec<u8>,
    /// Decode the reply's bytes and hand the result to the caller.
    pub complete: Complete,
}

impl EncodedCall {
    /// A call of `method` with encoded `args`, whose reply goes to `replier`.
    #[must_use]
    pub fn new<T, E>(method: MethodId, args: Vec<u8>, replier: Replier<T, E>) -> Self
    where
        T: Value + Send + 'static,
        E: Value + Send + 'static,
    {
        let complete = move |bytes: &[u8]| {
            // The caller may have stopped waiting; then nobody needs the reply.
            replier.send(decode_reply(bytes)).ok();
        };

        Self {
            method,
            args,
            complete: Box::new(complete),
        }
    }
}

/// Append argument `value` at position `index` (zero-based) to `args`.
pub fn encode_arg<T: Value>(value: &T, index: u32, args: &mut Vec<u8>) {
    encode_always(value, index.saturating_add(1), args);
}

/// Read every argument from `args` with `merge`, which takes the field id (one more than
/// the argument's position) and returns whether it knew it.
///
/// # Errors
///
/// Returns a [`DecodeError`] when `args` is malformed.
pub fn decode_args(
    args: &[u8],
    merge: impl FnMut(u32, Wire, &mut &[u8]) -> Result<bool, DecodeError>,
) -> Result<(), DecodeError> {
    for_each_field(args, merge)
}

/// The argument at `index` that [`decode_args`] read into `slot`.
///
/// # Errors
///
/// [`DecodeError::MissingField`] when the call did not carry it.
pub fn take_arg<T>(slot: Option<T>, index: u32) -> Result<T, DecodeError> {
    slot.ok_or(DecodeError::MissingField(index.saturating_add(1)))
}

/// Merge one occurrence of an argument into `slot`.
///
/// # Errors
///
/// Returns a [`DecodeError`] when the value is malformed.
pub fn merge_arg<T: Value>(
    slot: &mut Option<T>,
    id: u32,
    wire: Wire,
    input: &mut &[u8],
) -> Result<bool, DecodeError> {
    slot.merge(id, wire, input).map(|()| true)
}

/// Encode `result` as a reply.
#[must_use]
pub fn encode_reply<T: Value, E: Value>(result: &Result<T, CallError<E>>) -> Vec<u8> {
    let mut buf = Vec::new();
    match result {
        Ok(value) => encode_always(value, 1, &mut buf),
        Err(error) => encode_always(error, 2, &mut buf),
    }

    buf
}

/// Encode `error`, which no method raised, as a reply to any method.
#[must_use]
pub fn encode_failure(error: CallError) -> Vec<u8> {
    encode_reply::<(), Infallible>(&Err(error))
}

/// Decode a reply written by [`encode_reply`].
///
/// A field whose wire type does not fit `T` or `CallError<E>` fails the decode, as for
/// any codec field. A field that occurs twice keeps its last value; unknown fields are
/// skipped.
///
/// # Errors
///
/// The error the reply carries, or [`CallError::Transport`] for a malformed reply: one
/// that fails to decode, holds neither field, or holds both.
pub fn decode_reply<T: Value, E: Value>(bytes: &[u8]) -> Result<T, CallError<E>> {
    let (mut value, mut error) = (None, None);
    let decoded = for_each_field(bytes, |id, wire, input| match id {
        1 => value.merge(id, wire, input).map(|()| true),
        2 => error.merge(id, wire, input).map(|()| true),
        _ => Ok(false),
    });
    if let Err(error) = decoded {
        return Err(CallError::Transport(format!("malformed reply: {error}")));
    }

    match (value, error) {
        (Some(value), None) => Ok(value),
        (None, Some(error)) => Err(error),
        _ => Err(CallError::Transport("malformed reply".to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use raftor_domain::CallError;

    use super::decode_reply;
    use super::encode_reply;

    /// Whether `bytes`, decoded as a reply, is a transport error.
    fn is_transport<T: raftor_codec::Value, E: raftor_codec::Value>(bytes: &[u8]) -> bool {
        matches!(decode_reply::<T, E>(bytes), Err(CallError::Transport(_)))
    }

    /// A value under the wrong wire type is malformed, never read as the result.
    #[test]
    fn wrong_wire_type_is_malformed() {
        // Field 1 as length-delimited, for a varint result.
        assert!(is_transport::<u64, Infallible>(&[0x0a, 0x01, 0x05]));
        // Field 1 as varint, for a string.
        assert!(is_transport::<String, Infallible>(&[0x08, 0x05]));
        // Field 1 holding a truncated key, for the empty result.
        assert!(is_transport::<(), Infallible>(&[0x0a, 0x01, 0x80]));
        // Field 2 as varint, for the error.
        assert!(is_transport::<(), Infallible>(&[0x10, 0x05]));
    }

    /// No field, or both, is malformed.
    #[test]
    fn missing_or_both_fields_are_malformed() {
        assert!(is_transport::<u64, Infallible>(&[]));

        let mut both = encode_reply::<u64, Infallible>(&Ok(1));
        both.extend(encode_reply::<u64, Infallible>(&Err(CallError::Timeout)));
        assert!(is_transport::<u64, Infallible>(&both));
    }

    /// The empty result and an application error round-trip.
    #[test]
    fn round_trips() {
        let ok = encode_reply::<(), u32>(&Ok(()));
        assert_eq!(decode_reply::<(), u32>(&ok), Ok(()));

        let app = encode_reply::<(), u32>(&Err(CallError::Application(0)));
        assert_eq!(
            decode_reply::<(), u32>(&app),
            Err(CallError::Application(0))
        );
    }
}
