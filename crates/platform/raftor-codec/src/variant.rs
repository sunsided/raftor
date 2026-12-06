//! Enums as values: one variant, tagged with its id, holding its fields as a message.
//!
//! `#[derive(raftor::Message)]` on an enum implements [`Value`](crate::Value) with these two
//! functions. An enum value is length-delimited; inside it is exactly one field whose id is
//! the variant's `#[id(n)]` and whose value is the variant's fields, encoded like a message
//! (empty for a unit variant). Like a protobuf `oneof`, variants can be added; a reader that
//! does not know a variant fails with [`DecodeError::UnknownVariant`].

use crate::DecodeError;
use crate::Wire;
use crate::varint;

/// Append variant `id` with the encoded fields `body` as one length-delimited value.
#[doc(hidden)]
pub fn encode_variant(id: u32, body: &[u8], buf: &mut Vec<u8>) {
    let mut content = Vec::new();
    varint::write_key(id, Wire::Len, &mut content);
    write_len_prefixed(body, &mut content);
    write_len_prefixed(&content, buf);
}

/// Read one value written by [`encode_variant`] from the front of `input`: the variant's id
/// and its encoded fields. Anything after the first field inside the value is ignored, as
/// unknown fields are in a message.
///
/// # Errors
///
/// Returns a [`DecodeError`] when the value is truncated or its field is not
/// length-delimited.
#[doc(hidden)]
pub fn decode_variant<'a>(input: &mut &'a [u8]) -> Result<(u32, &'a [u8]), DecodeError> {
    let mut content = varint::read_len(input)?;
    let (id, wire) = varint::read_key(&mut content)?;
    if wire != Wire::Len {
        return Err(DecodeError::WireMismatch { id });
    }

    Ok((id, varint::read_len(&mut content)?))
}

/// Append `bytes` with a varint length prefix.
fn write_len_prefixed(bytes: &[u8], buf: &mut Vec<u8>) {
    varint::write(u64::try_from(bytes.len()).expect("usize fits u64"), buf);
    buf.extend_from_slice(bytes);
}
