//! `#[derive(raftor::Message)]` on enums: variants round-trip, inside messages too, and an
//! unknown variant fails to decode.

use raftor::__private::codec::DecodeError;
use raftor::__private::codec::Message;
use raftor::__private::codec::Value;

/// Why a transfer failed: a unit and a struct variant.
#[derive(Clone, Debug, PartialEq, Eq, raftor::Message)]
pub enum TransferError {
    /// The account is closed.
    #[id(1)]
    Closed,
    /// The balance is lower than the amount.
    #[id(2)]
    InsufficientFunds {
        /// The balance at the time of the request.
        #[id(1)]
        balance: u64,
        /// The amount asked for.
        #[id(2)]
        needed: u64,
    },
}

/// A message holding the enum, optionally.
#[derive(Debug, Default, PartialEq, raftor::Message)]
pub struct Outcome {
    /// The error, if any.
    #[id(1)]
    error: Option<TransferError>,
    /// A note.
    #[id(2)]
    note: String,
}

/// Encode `value` alone and decode it back.
fn round_trip(value: &TransferError) -> Result<TransferError, DecodeError> {
    let mut buf = Vec::new();
    value.encode_value(&mut buf);

    TransferError::decode_value(&mut buf.as_slice())
}

/// Unit and struct variants read back as written, a zero field included.
#[test]
fn variants_round_trip() {
    for error in [
        TransferError::Closed,
        TransferError::InsufficientFunds {
            balance: 3,
            needed: 0,
        },
    ] {
        assert_eq!(round_trip(&error), Ok(error));
    }
}

/// An enum inside a message round-trips, and its absence reads as `None`.
#[test]
fn enum_fields_round_trip() {
    let outcome = Outcome {
        error: Some(TransferError::InsufficientFunds {
            balance: 5,
            needed: 9,
        }),
        note: "late".to_owned(),
    };

    assert_eq!(Outcome::decode(&outcome.encode()), Ok(outcome));
    assert_eq!(
        Outcome::decode(&Outcome::default().encode()),
        Ok(Outcome::default())
    );
}

/// A variant whose fields all hold their default is still written, so `Some` of it does not
/// read back as `None`.
#[test]
fn all_default_variant_is_not_none() {
    let outcome = Outcome {
        error: Some(TransferError::InsufficientFunds {
            balance: 0,
            needed: 0,
        }),
        note: String::new(),
    };

    assert_ne!(outcome.encode(), Vec::<u8>::new());
    assert_eq!(Outcome::decode(&outcome.encode()), Ok(outcome));
}

/// A variant id the reader does not know is an error, not a silent default.
#[test]
fn unknown_variant_fails() {
    let mut buf = Vec::new();
    raftor::__private::codec::encode_variant(9, &[], &mut buf);

    assert_eq!(
        TransferError::decode_value(&mut buf.as_slice()),
        Err(DecodeError::UnknownVariant(9))
    );
}
