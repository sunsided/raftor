//! [`Op`]: what a replica group's log carries, and its [`Outcome`].

use std::fmt;

use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::storage::Etag;
use serde::Deserialize;
use serde::Serialize;

/// A change to one grain's record, proposed by the shard's owner and applied once committed.
/// The grain is named by its type id and the canonical bytes of its key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    /// Replace the record with `data`, as [`GrainStorage::write`] does.
    ///
    /// [`GrainStorage::write`]: raftor_domain::storage::GrainStorage::write
    Write {
        /// The grain's type id.
        type_id: u32,
        /// The canonical bytes of the grain's key.
        key: Vec<u8>,
        /// The encoded Grain State.
        data: Vec<u8>,
        /// The version the writer last saw; `None` when it saw no record.
        expected: Option<Etag>,
        /// The writer's Epoch.
        epoch: Epoch,
    },
    /// Delete the record, as [`GrainStorage::clear`] does.
    ///
    /// [`GrainStorage::clear`]: raftor_domain::storage::GrainStorage::clear
    Clear {
        /// The grain's type id.
        type_id: u32,
        /// The canonical bytes of the grain's key.
        key: Vec<u8>,
        /// The version the writer last saw.
        expected: Etag,
    },
}

impl Op {
    /// A write of `data` to the record of `id`.
    #[must_use]
    pub fn write(id: &GrainId, data: Vec<u8>, expected: Option<Etag>, epoch: Epoch) -> Self {
        Self::Write {
            type_id: id.type_id.0,
            key: id.key.as_bytes().to_vec(),
            data,
            expected,
            epoch,
        }
    }

    /// A clear of the record of `id`.
    #[must_use]
    pub fn clear(id: &GrainId, expected: Etag) -> Self {
        Self::Clear {
            type_id: id.type_id.0,
            key: id.key.as_bytes().to_vec(),
            expected,
        }
    }
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Write { type_id, epoch, .. } => {
                write!(f, "write a grain of type {type_id} under epoch {}", epoch.0)
            }
            Self::Clear { type_id, .. } => write!(f, "clear a grain of type {type_id}"),
        }
    }
}

/// The key a record is kept under: its grain's type id and key bytes.
pub(crate) type RecordKey = (u32, Vec<u8>);

/// The [`RecordKey`] of `id`.
pub(crate) fn record_key(id: &GrainId) -> RecordKey {
    (id.type_id.0, id.key.as_bytes().to_vec())
}

/// What applying an [`Op`] did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// The write was stored as this version.
    Written(Etag),
    /// The record was deleted.
    Cleared,
    /// The condition failed; the record is unchanged. `stored` is its version, `None` when
    /// there is no record.
    Conflict {
        /// The version currently stored.
        stored: Option<Etag>,
    },
    /// The entry carried no [`Op`]: a blank or membership entry.
    None,
}
