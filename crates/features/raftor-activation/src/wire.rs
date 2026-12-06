//! Calls and replies as bytes, for calls between nodes (ROADMAP step 4).
//!
//! A call's arguments are a message: argument `i` is field `i + 1`, always written, so a
//! default value is told apart from a missing one. The generated `Grain::encode_call` writes
//! them, and `Grain::call_encoded` reads them back on the receiving node and runs the call.
//!
//! A reply is a message with exactly one field: 1 holds the method's result, 2 its
//! [`CallError`], encoded as an enum value.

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
/// # Errors
///
/// The error the reply carries, or [`CallError::Transport`] for a malformed reply.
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
