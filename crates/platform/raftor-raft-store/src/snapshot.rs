//! [`SnapshotStore`]: the last snapshot of an in-memory state machine, next to its log.

use std::io;

use fjall::Database;
use fjall::Keyspace;
use fjall::KeyspaceCreateOptions;
use fjall::PersistMode;

/// The key the snapshot is stored under, after the store's prefix; there is only ever one
/// per store.
const LAST: &[u8] = b"last";

/// Keeps the last snapshot of a state machine in the `snapshot` keyspace of the log's
/// database (ADR 0010, amended).
///
/// The log is purged up to a snapshot once it is built, so a state machine that lives in
/// memory must save each snapshot here before it reports it built; a restart then loads it
/// and replays the log from there. The bytes are opaque: their format is the state
/// machine's.
#[derive(Clone)]
pub struct SnapshotStore {
    /// The log's database.
    db: Database,
    /// The `snapshot` keyspace.
    keyspace: Keyspace,
    /// The snapshot's key: the log's prefix ([`crate::FjallLogStore::group`]), then [`LAST`].
    key: Vec<u8>,
    /// Flush without fsync, for deterministic simulation ([`crate::FjallLogStore::inline_io`]).
    inline_io: bool,
}

impl SnapshotStore {
    /// The `snapshot` keyspace of `db`, created if absent, with the snapshot under `prefix`.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot open or create the keyspace.
    pub(crate) fn new(db: Database, prefix: &[u8], inline_io: bool) -> io::Result<Self> {
        let keyspace = db
            .keyspace("snapshot", KeyspaceCreateOptions::default)
            .map_err(io::Error::other)?;

        Ok(Self {
            db,
            keyspace,
            key: [prefix, LAST].concat(),
            inline_io,
        })
    }

    /// Replace the stored snapshot with `snapshot`, durably, before returning.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot write or sync it.
    pub fn save(&self, snapshot: &[u8]) -> io::Result<()> {
        self.keyspace
            .insert(&self.key, snapshot)
            .map_err(io::Error::other)?;
        let mode = if self.inline_io {
            PersistMode::Buffer
        } else {
            PersistMode::SyncAll
        };

        self.db.persist(mode).map_err(io::Error::other)
    }

    /// The stored snapshot; `None` if none was saved.
    ///
    /// # Errors
    ///
    /// Fails when fjall cannot read it.
    pub fn load(&self) -> io::Result<Option<Vec<u8>>> {
        let snapshot = self.keyspace.get(&self.key).map_err(io::Error::other)?;

        Ok(snapshot.map(|bytes| bytes.to_vec()))
    }
}
