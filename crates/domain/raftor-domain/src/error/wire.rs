//! [`CallError`] as a codec value, for replies between nodes.
//!
//! Encoded as an enum (ADR 0008, amended): one variant id per variant, in declaration order
//! from 1. [`CallError::Application`] holds the method's error and
//! [`CallError::Transport`] its text, each as field 1 of the variant.

use raftor_codec::DecodeError;
use raftor_codec::Field;
use raftor_codec::Value;
use raftor_codec::Wire;
use raftor_codec::decode_variant;
use raftor_codec::encode_always;
use raftor_codec::encode_variant;
use raftor_codec::for_each_field;

use crate::CallError;

impl<E: Value> Value for CallError<E> {
    const WIRE: Wire = Wire::Len;

    fn encode_value(&self, buf: &mut Vec<u8>) {
        let mut body = Vec::new();
        let id = match self {
            Self::Application(error) => {
                encode_always(error, 1, &mut body);
                1
            }
            Self::Deadlock => 2,
            Self::Timeout => 3,
            Self::Cancelled => 4,
            Self::Unavailable => 5,
            Self::VersionMismatch => 6,
            Self::Poisoned => 7,
            Self::Quarantined => 8,
            Self::Overloaded => 9,
            Self::Transport(text) => {
                text.encode_field(1, &mut body);
                10
            }
        };
        encode_variant(id, &body, buf);
    }

    fn decode_value(input: &mut &[u8]) -> Result<Self, DecodeError> {
        let (id, body) = decode_variant(input)?;
        Ok(match id {
            1 => {
                let mut error = None;
                for_each_field(body, |field, wire, input| match field {
                    1 => error.merge(field, wire, input).map(|()| true),
                    _ => Ok(false),
                })?;
                Self::Application(error.ok_or(DecodeError::MissingField(1))?)
            }
            2 => Self::Deadlock,
            3 => Self::Timeout,
            4 => Self::Cancelled,
            5 => Self::Unavailable,
            6 => Self::VersionMismatch,
            7 => Self::Poisoned,
            8 => Self::Quarantined,
            9 => Self::Overloaded,
            10 => {
                let mut text = String::new();
                for_each_field(body, |field, wire, input| match field {
                    1 => text.merge(field, wire, input).map(|()| true),
                    _ => Ok(false),
                })?;
                Self::Transport(text)
            }
            other => return Err(DecodeError::UnknownVariant(other)),
        })
    }

    fn is_default(&self) -> bool {
        false
    }
}
