//! The grain storage contract (ADR 0007).
//!
//! Each grain has one state record, keyed by its [`GrainId`]. Every write is conditional on
//! the [`Etag`] the writer last saw and fenced by the writer's [`Epoch`] (ADR 0004).

use std::fmt;

use crate::BoxFuture;
use crate::GrainId;

#[cfg(feature = "conformance")]
pub mod conformance;

/// A shard's ownership generation; writes under an older epoch are refused.
///
/// Single-node runtimes use [`Epoch::ZERO`] until shards exist.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct Epoch(pub u64);

impl Epoch {
    /// The epoch of a node that owns everything, before the control plane exists.
    pub const ZERO: Self = Self(0);
}

/// The version of a stored record: the epoch that wrote it and a counter.
///
/// `version` increases by one with every write to the record, regardless of epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct Etag {
    /// The epoch of the writer that produced this version.
    pub epoch: Epoch,
    /// The record's write counter, starting at 1 for the first write.
    pub version: u64,
}

/// A record read from storage: its bytes and their [`Etag`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    /// The encoded Grain State.
    pub data: Vec<u8>,
    /// The version these bytes belong to; pass it as `expected` to the next write.
    pub etag: Etag,
}

/// Why a storage operation failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StorageError {
    /// The stored version is not the one the writer expected, or it was written under a
    /// newer epoch. `stored` is the current version, `None` when there is no record.
    Conflict {
        /// The version currently stored.
        stored: Option<Etag>,
    },
    /// The provider could not complete the operation; the text says why.
    Unavailable(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict { stored } => write!(f, "write conflict, stored version {stored:?}"),
            Self::Unavailable(reason) => write!(f, "storage unavailable: {reason}"),
        }
    }
}

impl std::error::Error for StorageError {}

/// A store of Grain State records.
///
/// Implementations must make each operation atomic per record.
pub trait GrainStorage: Send + Sync + 'static {
    /// Read the record of `id`, or `None` if it has never been written or was cleared.
    ///
    /// # Errors
    ///
    /// [`StorageError::Unavailable`] when the provider fails.
    fn read<'a>(&'a self, id: &'a GrainId) -> BoxFuture<'a, Result<Option<Stored>, StorageError>>;

    /// Replace the record of `id` with `data`, if its current version is `expected` (`None`:
    /// no record exists) and it was not written under an epoch newer than `epoch`.
    ///
    /// Returns the new version: `epoch`, with the version counter incremented.
    ///
    /// # Errors
    ///
    /// [`StorageError::Conflict`] when the condition fails; [`StorageError::Unavailable`] when
    /// the provider fails.
    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> BoxFuture<'a, Result<Etag, StorageError>>;

    /// Delete the record of `id` if its current version is `expected`.
    ///
    /// Not fenced by Epoch separately: `expected` must be the exact stored version, and any
    /// write by a newer owner changes it, so an older owner's clear conflicts. A new owner
    /// clears with the version it read.
    ///
    /// # Errors
    ///
    /// [`StorageError::Conflict`] when the current version differs;
    /// [`StorageError::Unavailable`] when the provider fails.
    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// Whether the provider keeps state durably on this node only, as fjall does. A Shard
    /// that moves to another node would not find its state there, and an old record would
    /// come back if the Shard moved back. The runtime refuses such a provider in a cluster
    /// of more than one node (ADR 0007). `false` unless a provider says otherwise.
    fn single_node_only(&self) -> bool {
        false
    }
}

/// Check a conditional write against the stored version; providers share this rule.
///
/// Returns the version to store on success.
///
/// # Errors
///
/// [`StorageError::Conflict`] when `stored` differs from `expected` or was written under an
/// epoch newer than `epoch`.
pub fn check_write(
    stored: Option<Etag>,
    expected: Option<Etag>,
    epoch: Epoch,
) -> Result<Etag, StorageError> {
    let conflict = Err(StorageError::Conflict { stored });
    if stored != expected || stored.is_some_and(|etag| etag.epoch > epoch) {
        return conflict;
    }

    Ok(Etag {
        epoch,
        // A version counts the writes of one grain; 2^64 writes do not happen, and a wrap
        // would still differ from the stored version, so the write stays fenced.
        version: stored.map_or(1, |etag| etag.version.wrapping_add(1)),
    })
}

/// The length of the header that [`encode_record`] writes before a record's data: its
/// [`Etag`], epoch then version, each a big-endian `u64`.
pub const RECORD_HEADER: usize = 16;

/// The value that stores `data` under `etag` in a key-value provider: the
/// [`RECORD_HEADER`], then `data`.
#[must_use]
pub fn encode_record(etag: Etag, data: &[u8]) -> Vec<u8> {
    let mut value = Vec::with_capacity(RECORD_HEADER.saturating_add(data.len()));
    value.extend_from_slice(&etag.epoch.0.to_be_bytes());
    value.extend_from_slice(&etag.version.to_be_bytes());
    value.extend_from_slice(data);
    value
}

/// The record in `value`, as [`encode_record`] wrote it.
///
/// # Errors
///
/// [`StorageError::Unavailable`] for a value shorter than its header.
pub fn decode_record(value: &[u8]) -> Result<Stored, StorageError> {
    let missing = || StorageError::Unavailable("a stored record is shorter than its etag".into());
    let (epoch, rest) = value.split_first_chunk().ok_or_else(missing)?;
    let (version, data) = rest.split_first_chunk().ok_or_else(missing)?;

    Ok(Stored {
        data: data.to_vec(),
        etag: Etag {
            epoch: Epoch(u64::from_be_bytes(*epoch)),
            version: u64::from_be_bytes(*version),
        },
    })
}

#[cfg(test)]
mod tests {
    //! The conditional write rule.

    use super::*;

    /// A version stored under `epoch` with counter `version`.
    fn etag(epoch: u64, version: u64) -> Etag {
        Etag {
            epoch: Epoch(epoch),
            version,
        }
    }

    /// The first write creates version 1; later writes increment it.
    #[test]
    fn versions_increment() {
        assert_eq!(check_write(None, None, Epoch(3)), Ok(etag(3, 1)));
        assert_eq!(
            check_write(Some(etag(3, 1)), Some(etag(3, 1)), Epoch(4)),
            Ok(etag(4, 2))
        );
    }

    /// A record survives its encoding, and a value without a header is refused.
    #[test]
    fn records_round_trip() {
        let stored = decode_record(&encode_record(etag(7, 3), b"state")).unwrap();
        assert_eq!(
            (stored.etag, stored.data.as_slice()),
            (etag(7, 3), &b"state"[..])
        );
        assert!(decode_record(b"short").is_err(), "a value without a header");
        assert!(
            decode_record(&[0; 15]).is_err(),
            "a value without a version"
        );
    }

    /// A stale expected version conflicts.
    #[test]
    fn stale_version_conflicts() {
        let stored = Some(etag(1, 2));

        assert_eq!(
            check_write(stored, Some(etag(1, 1)), Epoch(1)),
            Err(StorageError::Conflict { stored })
        );
        assert!(check_write(stored, None, Epoch(1)).is_err());
    }

    /// A writer from an older epoch is fenced off even with the right version.
    #[test]
    fn older_epoch_is_fenced() {
        let stored = Some(etag(5, 2));

        assert!(check_write(stored, stored, Epoch(4)).is_err());
    }
}
