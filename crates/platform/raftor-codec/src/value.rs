//! Single values: integers, booleans, strings and nested messages.

use crate::DecodeError;
use crate::Message;
use crate::Wire;
use crate::varint;

/// A type that encodes as one value of one wire type.
///
/// Implemented for `bool`, the unsigned and signed integers up to 64 bits, [`String`],
/// [`Bytes`], and every [`Message`] (as a nested, length-delimited message).
pub trait Value: Sized {
    /// The wire type every value of this type uses.
    const WIRE: Wire;

    /// Append the value, without key, to `buf`.
    fn encode_value(&self, buf: &mut Vec<u8>);

    /// Read one value from the front of `input`.
    ///
    /// # Errors
    ///
    /// Returns a [`DecodeError`] when the bytes are truncated or out of range for the type.
    fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError>;

    /// Whether the value equals the type's default and can be left out.
    fn is_default(&self) -> bool;
}

/// Decode a value of field `id`, rejecting a wire type that does not fit `T`.
pub(crate) fn decode_checked<T: Value>(
    id: u32,
    wire: Wire,
    input: &mut &[u8],
) -> Result<T, DecodeError> {
    if wire != T::WIRE {
        return Err(DecodeError::WireMismatch { id });
    }

    T::decode_value(input)
}

/// Implement [`Value`] for unsigned integers as plain varints.
macro_rules! unsigned {
    ($($ty:ty),*) => {$(
        impl Value for $ty {
            const WIRE: Wire = Wire::Varint;

            fn encode_value(&self, buf: &mut Vec<u8>) {
                varint::write(u64::from(*self), buf);
            }

            fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
                Self::try_from(varint::read(input)?).map_err(|_| DecodeError::OutOfRange)
            }

            fn is_default(&self) -> bool {
                *self == 0
            }
        }
    )*};
}

unsigned!(u8, u16, u32, u64);

/// Implement [`Value`] for signed integers as zigzag varints, so small negatives stay short.
macro_rules! signed {
    ($($ty:ty),*) => {$(
        impl Value for $ty {
            const WIRE: Wire = Wire::Varint;

            fn encode_value(&self, buf: &mut Vec<u8>) {
                let wide = i64::from(*self);
                varint::write(((wide << 1) ^ (wide >> 63)).cast_unsigned(), buf);
            }

            fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
                let raw = varint::read(input)?;
                let wide = (raw >> 1).cast_signed() ^ (raw & 1).cast_signed().wrapping_neg();

                Self::try_from(wide).map_err(|_| DecodeError::OutOfRange)
            }

            fn is_default(&self) -> bool {
                *self == 0
            }
        }
    )*};
}

signed!(i8, i16, i32, i64);

impl Value for bool {
    const WIRE: Wire = Wire::Varint;

    fn encode_value(&self, buf: &mut Vec<u8>) {
        varint::write(u64::from(*self), buf);
    }

    fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
        match varint::read(input)? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DecodeError::OutOfRange),
        }
    }

    fn is_default(&self) -> bool {
        !*self
    }
}

impl Value for String {
    const WIRE: Wire = Wire::Len;

    fn encode_value(&self, buf: &mut Vec<u8>) {
        write_len_prefixed(self.as_bytes(), buf);
    }

    fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
        let bytes = varint::read_len(input)?;

        Self::from_utf8(bytes.to_vec()).map_err(|_| DecodeError::InvalidUtf8)
    }

    fn is_default(&self) -> bool {
        self.is_empty()
    }
}

/// Raw bytes as one length-delimited value, as protobuf's `bytes`. A plain `Vec<u8>` field
/// is a repeated `u8` instead.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Bytes(pub Vec<u8>);

impl Value for Bytes {
    const WIRE: Wire = Wire::Len;

    fn encode_value(&self, buf: &mut Vec<u8>) {
        write_len_prefixed(&self.0, buf);
    }

    fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
        Ok(Self(varint::read_len(input)?.to_vec()))
    }

    fn is_default(&self) -> bool {
        self.0.is_empty()
    }
}

impl<M: Message> Value for M {
    const WIRE: Wire = Wire::Len;

    fn encode_value(&self, buf: &mut Vec<u8>) {
        write_len_prefixed(&self.encode(), buf);
    }

    fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
        M::decode(varint::read_len(input)?)
    }

    fn is_default(&self) -> bool {
        self.encode().is_empty()
    }
}

/// Append `bytes` with a varint length prefix.
pub(crate) fn write_len_prefixed(bytes: &[u8], buf: &mut Vec<u8>) {
    varint::write(u64::try_from(bytes.len()).expect("usize fits u64"), buf);
    buf.extend_from_slice(bytes);
}

/// No value exists, so nothing is ever encoded; decoding always fails. The error type of a
/// grain method that cannot fail.
impl Value for std::convert::Infallible {
    const WIRE: Wire = Wire::Len;

    fn encode_value(&self, _buf: &mut Vec<u8>) {
        match *self {}
    }

    fn decode_value(_input: &mut &[u8]) -> Result<Self, DecodeError> {
        Err(DecodeError::UnknownVariant(0))
    }

    fn is_default(&self) -> bool {
        match *self {}
    }
}
