//! [`SnapshotKeeper`]: the latest snapshot of an in-memory state machine, and the
//! encoding its snapshots share.

use std::io;
use std::io::Cursor;
use std::ops::RangeInclusive;

use openraft::RaftTypeConfig;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::SnapshotOf;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::SnapshotStore;

/// Keeps the latest snapshot an in-memory state machine built or installed, and saves it
/// to a [`SnapshotStore`] first, if there is one.
///
/// The state machine owns the snapshot's data and its format; the keeper stores the data
/// next to openraft's snapshot meta as the first format byte, then the postcard encoding of
/// the meta and the data, in that order.
pub struct SnapshotKeeper<C>
where
    C: RaftTypeConfig,
{
    /// Where snapshots are saved; `None` keeps them in memory only.
    store: Option<SnapshotStore>,

    /// The format bytes a saved snapshot may start with; the last is the one written.
    formats: RangeInclusive<u8>,

    /// The latest snapshot's meta and data; `None` until one is built or installed.
    latest: Option<(SnapshotMetaOf<C>, Vec<u8>)>,
}

impl<C> SnapshotKeeper<C>
where
    C: RaftTypeConfig,
{
    /// A keeper that holds snapshots in memory only.
    #[must_use]
    pub fn in_memory(formats: RangeInclusive<u8>) -> Self {
        Self {
            store: None,
            formats,
            latest: None,
        }
    }

    /// A keeper that saves every snapshot to `store`, starting from the one saved there,
    /// which may be in any of `formats`.
    ///
    /// # Errors
    ///
    /// Fails when the saved snapshot cannot be read or decoded.
    pub fn with_store(store: SnapshotStore, formats: RangeInclusive<u8>) -> io::Result<Self> {
        let latest = store
            .load()?
            .map(|bytes| decode_snapshot(formats.clone(), &bytes))
            .transpose()?;

        Ok(Self {
            store: Some(store),
            formats,
            latest,
        })
    }

    /// The latest snapshot's data, to restore the state machine from; `None` if there is
    /// none.
    #[must_use]
    pub fn data(&self) -> Option<&[u8]> {
        self.latest.as_ref().map(|(_, data)| data.as_slice())
    }

    /// Keep the snapshot of `data` as the latest, saving it to the store first, if there is
    /// one.
    ///
    /// # Errors
    ///
    /// Fails when the snapshot cannot be encoded or saved; the previous one is kept then.
    pub fn keep(&mut self, meta: SnapshotMetaOf<C>, data: Vec<u8>) -> io::Result<()> {
        let latest = (meta, data);
        if let Some(store) = &self.store {
            store.save(&encode_snapshot(*self.formats.end(), &latest)?)?;
        }
        self.latest = Some(latest);

        Ok(())
    }

    /// Keep the snapshot of `data` as the latest, like [`Self::keep`], and return it.
    ///
    /// # Errors
    ///
    /// Fails when the snapshot cannot be encoded or saved.
    pub fn build(
        &mut self,
        meta: SnapshotMetaOf<C>,
        data: Vec<u8>,
    ) -> io::Result<SnapshotOf<C, Cursor<Vec<u8>>>> {
        self.keep(meta.clone(), data.clone())?;

        Ok(SnapshotOf::<C, Cursor<Vec<u8>>> {
            meta,
            snapshot: Cursor::new(data),
        })
    }

    /// The latest snapshot; `None` until one is built or installed.
    #[must_use]
    pub fn current(&self) -> Option<SnapshotOf<C, Cursor<Vec<u8>>>> {
        self.latest
            .as_ref()
            .map(|(meta, data)| SnapshotOf::<C, Cursor<Vec<u8>>> {
                meta: meta.clone(),
                snapshot: Cursor::new(data.clone()),
            })
    }
}

/// `format`, then the postcard encoding of `value`.
///
/// # Errors
///
/// Fails when `value` cannot be encoded.
pub fn encode_snapshot<T>(format: u8, value: &T) -> io::Result<Vec<u8>>
where
    T: Serialize,
{
    postcard::to_extend(value, vec![format]).map_err(io::Error::other)
}

/// The value [`encode_snapshot`] wrote into `bytes` in one of `formats`, whose encodings
/// of the value are the same.
///
/// # Errors
///
/// Fails with `InvalidData` when `bytes` is in another format, and fails when the value
/// does not decode.
pub fn decode_snapshot<T>(formats: RangeInclusive<u8>, bytes: &[u8]) -> io::Result<T>
where
    T: DeserializeOwned,
{
    match bytes.split_first() {
        Some((format, encoded)) if formats.contains(format) => {
            postcard::from_bytes(encoded).map_err(io::Error::other)
        }
        other => {
            let format = other.map(|(format, _)| *format);
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot format {format:?}, expected {}", formats.end()),
            ))
        }
    }
}
