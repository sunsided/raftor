//! Field-tagged encoding for message bodies and Grain State (ADR 0008).
//!
//! A [`Message`] encodes as a sequence of fields. Each field starts with a key, the varint
//! `id << 3 | wire type`, followed by its value:
//!
//! | Wire type | Value |
//! |---|---|
//! | [`Wire::Varint`] (0) | LEB128 varint; signed integers are zigzag-encoded |
//! | [`Wire::Len`] (2) | varint length, then that many bytes (strings, nested messages) |
//!
//! The layout is protobuf-compatible for these two wire types. Fields that hold their default
//! value are left out, a decoder skips ids it does not know, and missing ids decode as their
//! default. Fields can therefore be added and removed without breaking old readers or old
//! data, as long as an id is never reused for a different type.
//!
//! [`Option`] fields are written whenever they are `Some`, even holding a default value, and a
//! [`Vec`] writes one field per element (a repeated field).
//!
//! Grain code derives [`Message`] through `#[derive(raftor::Message)]` with `#[id(n)]` on every
//! field, so the encoder behind it can change without touching grain code. On an enum, the
//! derive implements [`Value`] instead: `#[id(n)]` on every variant and on every field of a
//! struct variant, encoded as in [`encode_variant`].

#![forbid(unsafe_code)]

mod value;
mod variant;
mod varint;

use std::fmt;

pub use crate::value::Bytes;
pub use crate::value::Value;
pub use crate::variant::decode_variant;
pub use crate::variant::encode_variant;

/// How a field's value is laid out after its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wire {
    /// A single varint.
    Varint = 0,
    /// A varint length, then that many bytes.
    Len = 2,
}

impl Wire {
    /// The wire type's three-bit code, as it appears in a field key.
    pub(crate) fn bits(self) -> u64 {
        match self {
            Self::Varint => 0,
            Self::Len => 2,
        }
    }
}

/// Why a byte sequence could not be decoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// The input ended in the middle of a key or value.
    Truncated,
    /// A varint ran longer than ten bytes or overflowed 64 bits.
    VarintOverflow,
    /// A key named a wire type other than 0 or 2.
    UnknownWire(u8),
    /// A known field arrived with a wire type that does not fit its declared type.
    WireMismatch {
        /// The field id that arrived with the wrong wire type.
        id: u32,
    },
    /// A varint did not fit the field's integer type, or a key's id did not fit `u32`.
    OutOfRange,
    /// A string field held bytes that are not UTF-8.
    InvalidUtf8,
    /// An enum value named a variant id the reader does not know.
    UnknownVariant(u32),
    /// A field that must be present, such as a call argument, was missing.
    MissingField(u32),
    /// A repeated field held more than [`MAX_REPEATED`] elements.
    TooManyElements(u32),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => f.write_str("input ended inside a field"),
            Self::VarintOverflow => f.write_str("varint longer than 64 bits"),
            Self::UnknownWire(wire) => write!(f, "unknown wire type {wire}"),
            Self::WireMismatch { id } => write!(f, "field {id} has the wrong wire type"),
            Self::OutOfRange => f.write_str("value out of range for its field"),
            Self::InvalidUtf8 => f.write_str("string field is not UTF-8"),
            Self::UnknownVariant(id) => write!(f, "unknown enum variant {id}"),
            Self::MissingField(id) => write!(f, "required field {id} is missing"),
            Self::TooManyElements(id) => {
                write!(
                    f,
                    "repeated field {id} has more than {MAX_REPEATED} elements"
                )
            }
        }
    }
}

impl std::error::Error for DecodeError {}

/// A struct encoded field by field. Derive it with `#[derive(raftor::Message)]`.
///
/// The derive implements [`Message::encode_fields`] and [`Message::merge_field`]; the provided
/// [`Message::encode`] and [`Message::decode`] are the entry points.
///
/// # Examples
///
/// A hand-written implementation, equivalent to what the derive generates:
///
/// ```
/// use raftor_codec::{DecodeError, Field, Message, Wire};
///
/// #[derive(Debug, Default, PartialEq)]
/// struct Balance {
///     amount: u64,
/// }
///
/// impl Message for Balance {
///     fn encode_fields(&self, buf: &mut Vec<u8>) {
///         self.amount.encode_field(1, buf);
///     }
///
///     fn merge_field(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<bool, DecodeError> {
///         match id {
///             1 => self.amount.merge(id, wire, input).map(|()| true),
///             _ => Ok(false),
///         }
///     }
/// }
///
/// let bytes = Balance { amount: 300 }.encode();
/// assert_eq!(Balance::decode(&bytes), Ok(Balance { amount: 300 }));
/// ```
pub trait Message: Default {
    /// Append every non-default field, key and value, to `buf`.
    fn encode_fields(&self, buf: &mut Vec<u8>);

    /// Decode the value of field `id` from the front of `input` into `self`.
    ///
    /// Returns `Ok(false)` without consuming anything when `id` is unknown, so that the caller
    /// skips the value.
    ///
    /// # Errors
    ///
    /// Returns a [`DecodeError`] when the value is malformed or `wire` does not fit the field.
    fn merge_field(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<bool, DecodeError>;

    /// Encode `self` into a new buffer.
    fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        self.encode_fields(&mut buf);

        buf
    }

    /// Decode a message, skipping unknown fields and defaulting missing ones.
    ///
    /// # Errors
    ///
    /// Returns a [`DecodeError`] when `bytes` is truncated or a field is malformed.
    fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut message = Self::default();
        for_each_field(bytes, |id, wire, input| {
            message.merge_field(id, wire, input)
        })?;

        Ok(message)
    }
}

/// Read every field of `bytes` with `merge`, which returns `Ok(false)` without consuming
/// anything for an id it does not know; those fields are skipped.
///
/// # Errors
///
/// Returns a [`DecodeError`] when `bytes` is truncated or `merge` fails.
#[doc(hidden)]
pub fn for_each_field(
    mut bytes: &[u8],
    mut merge: impl FnMut(u32, Wire, &mut &[u8]) -> Result<bool, DecodeError>,
) -> Result<(), DecodeError> {
    while !bytes.is_empty() {
        let (id, wire) = varint::read_key(&mut bytes)?;
        if !merge(id, wire, &mut bytes)? {
            varint::skip(wire, &mut bytes)?;
        }
    }

    Ok(())
}

/// Append `value` as field `id` even when it holds its default, so that the reader can tell
/// it apart from a missing field.
#[doc(hidden)]
pub fn encode_always<T: Value>(value: &T, id: u32, buf: &mut Vec<u8>) {
    varint::write_key(id, T::WIRE, buf);
    value.encode_value(buf);
}

/// A struct field: how a field type writes itself under an id and reads itself back.
///
/// Implemented for every [`Value`], and for [`Option`] and [`Vec`] of values.
pub trait Field {
    /// Append the field's key and value to `buf`, or nothing when it holds its default.
    fn encode_field(&self, id: u32, buf: &mut Vec<u8>);

    /// Decode one occurrence of the field from the front of `input` into `self`.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::WireMismatch`] when `wire` does not fit the field type, or the
    /// value's own error when it is malformed.
    fn merge(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<(), DecodeError>;
}

/// The empty message: the state of a grain that keeps nothing.
impl Message for () {
    fn encode_fields(&self, _buf: &mut Vec<u8>) {}

    fn merge_field(
        &mut self,
        _id: u32,
        _wire: Wire,
        _input: &mut &[u8],
    ) -> Result<bool, DecodeError> {
        Ok(false)
    }
}

impl<T: Value> Field for T {
    fn encode_field(&self, id: u32, buf: &mut Vec<u8>) {
        if !self.is_default() {
            varint::write_key(id, T::WIRE, buf);
            self.encode_value(buf);
        }
    }

    fn merge(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<(), DecodeError> {
        *self = value::decode_checked(id, wire, input)?;

        Ok(())
    }
}

impl<T: Value> Field for Option<T> {
    fn encode_field(&self, id: u32, buf: &mut Vec<u8>) {
        if let Some(value) = self {
            varint::write_key(id, T::WIRE, buf);
            value.encode_value(buf);
        }
    }

    fn merge(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<(), DecodeError> {
        *self = Some(value::decode_checked(id, wire, input)?);

        Ok(())
    }
}

/// The most elements a repeated field decodes into. An element costs the sender two bytes
/// but may take many times that in memory (a `String` takes 24), so the frame limit alone
/// would let a small input grow into a large allocation. Blobs belong in [`Bytes`], which
/// is one value, not one element per byte.
pub const MAX_REPEATED: usize = 1 << 16;

impl<T: Value> Field for Vec<T> {
    fn encode_field(&self, id: u32, buf: &mut Vec<u8>) {
        for value in self {
            varint::write_key(id, T::WIRE, buf);
            value.encode_value(buf);
        }
    }

    fn merge(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<(), DecodeError> {
        if self.len() >= MAX_REPEATED {
            return Err(DecodeError::TooManyElements(id));
        }
        self.push(value::decode_checked(id, wire, input)?);

        Ok(())
    }
}
