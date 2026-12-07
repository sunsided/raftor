//! [`Records`]: openraft's state machine over a replicated shard's grain records.

use std::collections::BTreeMap;
use std::io;
use std::io::Cursor;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use futures_util::Stream;
use futures_util::TryStreamExt;
use openraft::BasicNode;
use openraft::OptionalSend;
use openraft::RaftTypeConfig;
use openraft::alias::CommittedLeaderIdOf;
use openraft::alias::EntryOf;
use openraft::alias::LogIdOf;
use openraft::alias::MembershipOf;
use openraft::alias::PayloadOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::SnapshotOf;
use openraft::alias::StoredMembershipOf;
use openraft::impls::ChangeMembers;
use openraft::impls::Entry;
use openraft::impls::EntryPayload;
use openraft::impls::Membership;
use openraft::storage::EntryResponder;
use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use raftor_domain::GrainId;
use raftor_domain::storage::Etag;
use raftor_domain::storage::Stored;
use raftor_domain::storage::check_write;
use raftor_raft_store::SnapshotStore;
use serde::Deserialize;
use serde::Serialize;

use crate::op::Op;
use crate::op::Outcome;
use crate::op::RecordKey;
use crate::op::record_key;

/// What a type configuration must fix for a replica group: [`Op`]s in, their [`Outcome`]
/// out, control-plane node ids as Raft node ids, nodes known by address, and openraft's own
/// membership, payload and entry types (the defaults of `declare_raft_types!`).
pub trait ReplicaConfig:
    RaftTypeConfig<
        D = Op,
        R = Outcome,
        NodeId = u64,
        Node = BasicNode,
        Membership = Membership<u64, BasicNode>,
        MembershipEdit = ChangeMembers<u64, BasicNode>,
        Payload = EntryPayload<Op, MembershipOf<Self>>,
        Entry = Entry<CommittedLeaderIdOf<Self>, PayloadOf<Self>>,
    >
{
}

impl<C> ReplicaConfig for C where
    C: RaftTypeConfig<
            D = Op,
            R = Outcome,
            NodeId = u64,
            Node = BasicNode,
            Membership = Membership<u64, BasicNode>,
            MembershipEdit = ChangeMembers<u64, BasicNode>,
            Payload = EntryPayload<Op, MembershipOf<C>>,
            Entry = Entry<CommittedLeaderIdOf<C>, PayloadOf<C>>,
        >
{
}

/// The first byte of every snapshot: version 1 is the postcard encoding of [`Applied`].
/// Raise it when that encoding changes, and keep reading the old one while snapshots of it
/// may still exist.
const SNAPSHOT_FORMAT: u8 = 1;

/// Everything applied so far; also the snapshot format.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Applied<C: ReplicaConfig> {
    /// The last log entry applied, of any kind.
    last_log: Option<LogIdOf<C>>,
    /// The last membership configuration applied.
    membership: StoredMembershipOf<C>,
    /// Every grain's record: its encoded state and version.
    records: BTreeMap<RecordKey, (Vec<u8>, Etag)>,
}

impl<C: ReplicaConfig> Default for Applied<C> {
    fn default() -> Self {
        Self {
            last_log: None,
            membership: StoredMembershipOf::<C>::default(),
            records: BTreeMap::new(),
        }
    }
}

impl<C: ReplicaConfig> Applied<C> {
    /// Apply `op` under the conditional write rule and return what it did.
    fn apply(&mut self, op: Op) -> Outcome {
        match op {
            Op::Write {
                type_id,
                key,
                data,
                expected,
                epoch,
            } => {
                let key = (type_id, key);
                let stored = self.records.get(&key).map(|(_, etag)| *etag);
                // check_write fails with a conflict over `stored` only.
                let Ok(etag) = check_write(stored, expected, epoch) else {
                    return Outcome::Conflict { stored };
                };

                self.records.insert(key, (data, etag));
                Outcome::Written(etag)
            }
            Op::Clear {
                type_id,
                key,
                expected,
            } => {
                let key = (type_id, key);
                let stored = self.records.get(&key).map(|(_, etag)| *etag);
                if stored != Some(expected) {
                    return Outcome::Conflict { stored };
                }

                self.records.remove(&key);
                Outcome::Cleared
            }
        }
    }
}

/// The latest snapshot built or installed; also what a [`SnapshotStore`] holds, after the
/// [`SNAPSHOT_FORMAT`] byte.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct StoredSnapshot<C: ReplicaConfig> {
    /// What the snapshot covers.
    meta: SnapshotMetaOf<C>,
    /// [`SNAPSHOT_FORMAT`], then the postcard encoding of [`Applied`].
    data: Vec<u8>,
}

/// The records and their latest snapshot, behind one lock.
struct Inner<C: ReplicaConfig> {
    /// The applied records.
    applied: Applied<C>,
    /// The latest snapshot; `None` until one is built or installed.
    snapshot: Option<StoredSnapshot<C>>,
}

/// What every clone of [`Records`] shares.
struct Shared<C: ReplicaConfig> {
    /// The applied records and the latest snapshot.
    inner: Mutex<Inner<C>>,
    /// Where snapshots are saved; `None` keeps them in memory only.
    store: Option<SnapshotStore>,
}

/// openraft's state machine over a replicated shard's grain records: a cheap, cloneable
/// handle; clones share one state.
///
/// shortcut: every record of the shard is held in memory and in each snapshot; a shard
/// whose records outgrow memory needs a state machine kept on disk.
pub struct Records<C: ReplicaConfig>(Arc<Shared<C>>);

impl<C: ReplicaConfig> Clone for Records<C> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<C: ReplicaConfig> Default for Records<C> {
    /// No records, before any log entry, with snapshots in memory only.
    fn default() -> Self {
        Self(Arc::new(Shared {
            inner: Mutex::new(Inner {
                applied: Applied::default(),
                snapshot: None,
            }),
            store: None,
        }))
    }
}

impl<C: ReplicaConfig> Records<C> {
    /// Records that save every snapshot to `store` before reporting it, starting from the
    /// snapshot saved there, if any.
    ///
    /// # Errors
    ///
    /// Fails when the saved snapshot cannot be read or decoded.
    pub fn with_store(store: SnapshotStore) -> io::Result<Self> {
        let snapshot = store
            .load()?
            .map(|bytes| decode::<StoredSnapshot<C>>(&bytes))
            .transpose()?;
        let applied = match &snapshot {
            Some(snapshot) => decode(&snapshot.data)?,
            None => Applied::default(),
        };

        Ok(Self(Arc::new(Shared {
            inner: Mutex::new(Inner { applied, snapshot }),
            store: Some(store),
        })))
    }

    /// The record of `id` as applied on this replica, or `None` if there is none.
    ///
    /// Only the group's leader, past a read barrier, holds every committed write; a caller
    /// must check that first (ADR 0015).
    #[must_use]
    pub fn read(&self, id: &GrainId) -> Option<Stored> {
        self.lock()
            .applied
            .records
            .get(&record_key(id))
            .map(|(data, etag)| Stored {
                data: data.clone(),
                etag: *etag,
            })
    }

    /// The last Raft log entry applied, of any kind; `None` before the first.
    #[must_use]
    pub fn last_applied(&self) -> Option<LogIdOf<C>> {
        self.lock().applied.last_log.clone()
    }

    /// Keep `snapshot` as the latest, saving it to the store first, if there is one.
    fn keep(&self, inner: &mut Inner<C>, snapshot: StoredSnapshot<C>) -> io::Result<()> {
        if let Some(store) = &self.0.store {
            store.save(&encode(&snapshot)?)?;
        }
        inner.snapshot = Some(snapshot);

        Ok(())
    }

    /// The lock, treating poisoning as the bug it is.
    ///
    /// # Panics
    ///
    /// Panics if a thread panicked while holding the lock. Nothing under the lock panics, so
    /// this only surfaces an earlier bug.
    fn lock(&self) -> MutexGuard<'_, Inner<C>> {
        self.0
            .inner
            .lock()
            .expect("records lock poisoned by an earlier panic")
    }

    /// Apply one entry and return its outcome.
    fn apply_entry(&self, entry: EntryOf<C>) -> Outcome {
        let mut inner = self.lock();
        let applied = &mut inner.applied;
        applied.last_log = Some(entry.log_id.clone());
        match entry.payload {
            EntryPayload::Blank => Outcome::None,
            EntryPayload::Membership(membership) => {
                applied.membership = StoredMembershipOf::<C>::new(Some(entry.log_id), membership);
                Outcome::None
            }
            EntryPayload::Normal(op) => applied.apply(op),
        }
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's traits are async, while these records are in memory"
)]
impl<C: ReplicaConfig> RaftSnapshotBuilder<C> for Records<C> {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<C, Cursor<Vec<u8>>>, io::Error> {
        let mut inner = self.lock();
        let data = encode(&inner.applied)?;
        let meta = SnapshotMetaOf::<C> {
            last_log_id: inner.applied.last_log.clone(),
            last_membership: inner.applied.membership.clone(),
        };
        let snapshot = StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };
        self.keep(&mut inner, snapshot)?;

        Ok(SnapshotOf::<C, Cursor<Vec<u8>>> {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's traits are async, while these records are in memory"
)]
impl<C: ReplicaConfig> RaftStateMachine<C> for Records<C> {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<C>>, StoredMembershipOf<C>), io::Error> {
        let inner = self.lock();
        Ok((
            inner.applied.last_log.clone(),
            inner.applied.membership.clone(),
        ))
    }

    async fn apply<S>(&mut self, mut entries: S) -> Result<(), io::Error>
    where
        S: Stream<Item = Result<EntryResponder<C>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let outcome = self.apply_entry(entry);
            if let Some(responder) = responder {
                responder.send(outcome);
            }
        }

        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<C>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let applied: Applied<C> = decode(&data)?;
        let mut inner = self.lock();
        let snapshot = StoredSnapshot {
            meta: meta.clone(),
            data,
        };
        self.keep(&mut inner, snapshot)?;
        inner.applied = applied;

        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<C, Self::SnapshotData>>, io::Error> {
        Ok(self
            .lock()
            .snapshot
            .as_ref()
            .map(|snapshot| SnapshotOf::<C, Self::SnapshotData> {
                meta: snapshot.meta.clone(),
                snapshot: Cursor::new(snapshot.data.clone()),
            }))
    }
}

/// [`SNAPSHOT_FORMAT`], then the postcard encoding of `value`.
fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    postcard::to_extend(value, vec![SNAPSHOT_FORMAT]).map_err(io::Error::other)
}

/// The value [`encode`] wrote into `bytes`.
fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    match bytes.split_first() {
        Some((&SNAPSHOT_FORMAT, encoded)) => {
            postcard::from_bytes(encoded).map_err(io::Error::other)
        }
        other => {
            let format = other.map(|(format, _)| *format);
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot format {format:?}, expected {SNAPSHOT_FORMAT}"),
            ))
        }
    }
}
