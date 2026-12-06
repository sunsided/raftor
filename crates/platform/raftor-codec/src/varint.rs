//! LEB128 varints and field keys.

use crate::DecodeError;
use crate::Wire;

/// Append `value` as an LEB128 varint: seven bits per byte, low bits first, high bit set on
/// every byte but the last.
pub(crate) fn write(mut value: u64, buf: &mut Vec<u8>) {
    while value >= 0x80 {
        buf.push(u8::try_from(value & 0x7F).expect("masked to seven bits") | 0x80);
        value >>= 7;
    }

    buf.push(u8::try_from(value).expect("below 0x80"));
}

/// Read an LEB128 varint from the front of `input`.
pub(crate) fn read(input: &mut &[u8]) -> Result<u64, DecodeError> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or(DecodeError::Truncated)?;
        *input = rest;
        let bits = u64::from(byte & 0x7F);
        if shift == 63 && bits > 1 {
            return Err(DecodeError::VarintOverflow);
        }

        value |= bits << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }

    Err(DecodeError::VarintOverflow)
}

/// Append the key of field `id` with wire type `wire`.
pub(crate) fn write_key(id: u32, wire: Wire, buf: &mut Vec<u8>) {
    write(u64::from(id) << 3 | wire.bits(), buf);
}

/// Read a field key and split it into id and wire type.
pub(crate) fn read_key(input: &mut &[u8]) -> Result<(u32, Wire), DecodeError> {
    let key = read(input)?;
    let id = u32::try_from(key >> 3).map_err(|_| DecodeError::OutOfRange)?;
    let wire = match key & 0b111 {
        0 => Wire::Varint,
        2 => Wire::Len,
        other => {
            return Err(DecodeError::UnknownWire(
                u8::try_from(other).map_err(|_| DecodeError::OutOfRange)?,
            ));
        }
    };

    Ok((id, wire))
}

/// Read a length prefix and split that many bytes off the front of `input`.
pub(crate) fn read_len<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], DecodeError> {
    let len = usize::try_from(read(input)?).map_err(|_| DecodeError::Truncated)?;
    if input.len() < len {
        return Err(DecodeError::Truncated);
    }

    let (bytes, rest) = input.split_at(len);
    *input = rest;

    Ok(bytes)
}

/// Skip one value of wire type `wire` at the front of `input`.
pub(crate) fn skip(wire: Wire, input: &mut &[u8]) -> Result<(), DecodeError> {
    match wire {
        Wire::Varint => read(input).map(drop),
        Wire::Len => read_len(input).map(drop),
    }
}

#[cfg(test)]
mod tests {
    //! Varint edge cases.

    use super::*;

    /// Values at the byte boundaries and the extremes round-trip.
    #[test]
    fn boundaries_round_trip() {
        for value in [0, 1, 127, 128, 16_383, 16_384, u64::MAX] {
            let mut buf = Vec::new();
            write(value, &mut buf);

            assert_eq!(read(&mut buf.as_slice()), Ok(value), "{value}");
        }
    }

    /// An eleven-byte varint overflows instead of wrapping.
    #[test]
    fn overlong_varint_is_rejected() {
        let bytes = [0xFF; 11];

        assert_eq!(read(&mut &bytes[..]), Err(DecodeError::VarintOverflow));
    }
}
