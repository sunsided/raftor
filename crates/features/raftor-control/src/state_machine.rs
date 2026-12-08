//! [`ControlStateMachine`]: openraft's state machine over [`ControlState`].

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
use raftor_domain::BoxFuture;
use raftor_domain::control::Command;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView;
use raftor_domain::control::Rejection;
use raftor_raft_store::SnapshotStore;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::watch;

/// What a type configuration must fix for the control plane: commands in, the command's
/// outcome out, control-plane node ids as Raft node ids, nodes known by address, and
/// openraft's own membership, payload and entry types (the defaults of `declare_raft_types!`).
pub trait ControlConfig:
    RaftTypeConfig<
        D = Command,
        R = Result<(), Rejection>,
        NodeId = u64,
        Node = BasicNode,
        Membership = Membership<u64, BasicNode>,
        MembershipEdit = ChangeMembers<u64, BasicNode>,
        Payload = EntryPayload<Command, MembershipOf<Self>>,
        Entry = Entry<CommittedLeaderIdOf<Self>, PayloadOf<Self>>,
    >
{
}

impl<C> ControlConfig for C where
    C: RaftTypeConfig<
            D = Command,
            R = Result<(), Rejection>,
            NodeId = u64,
            Node = BasicNode,
            Membership = Membership<u64, BasicNode>,
            MembershipEdit = ChangeMembers<u64, BasicNode>,
            Payload = EntryPayload<Command, MembershipOf<C>>,
            Entry = Entry<CommittedLeaderIdOf<C>, PayloadOf<C>>,
        >
{
}

/// The first byte of every snapshot: version 5 is the postcard encoding of [`Applied`]. Raise
/// it when that encoding changes, and keep reading the old one while snapshots of it may
/// still exist.
const SNAPSHOT_FORMAT: u8 = 7;

/// The format before the control state kept code digests (issue #197). Its encoding of
/// [`Applied`] lacks only the last field, which [`decode_applied`] appends.
const FORMAT_BEFORE_CODES: u8 = 6;

/// The format before the control state listed ephemeral members (issue #169). Its encoding
/// of [`Applied`] lacks the last two fields, which [`decode_applied`] appends.
const FORMAT_BEFORE_EPHEMERAL: u8 = 5;

/// The format before the control state kept the assignment Epochs of split shards (issue
/// #160). Its encoding of [`Applied`] lacks the last three fields, which [`decode_applied`]
/// appends.
const FORMAT_BEFORE_ASSIGNED: u8 = 4;

/// The format before the control state listed the replicas of shards (issue #130). Its
/// encoding of [`Applied`] lacks the last four fields, which [`decode_applied`] appends.
const FORMAT_BEFORE_REPLICAS: u8 = 3;

/// The format before the control state listed the incarnations of members (issue #127).
/// Its encoding of [`Applied`] lacks the last five fields, which [`decode_applied`] appends.
const FORMAT_BEFORE_INCARNATIONS: u8 = 2;

/// The format before the control state listed the versions members serve (issue #123). Its
/// encoding of [`Applied`] lacks the last six fields, which [`decode_applied`] appends.
const FORMAT_BEFORE_VERSIONS: u8 = 1;

/// Everything applied so far; also the snapshot format.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Applied<C: ControlConfig> {
    /// The last log entry applied, of any kind.
    last_log: Option<LogIdOf<C>>,
    /// The last membership configuration applied.
    membership: StoredMembershipOf<C>,
    /// The control-plane state.
    state: ControlState,
}

impl<C: ControlConfig> Default for Applied<C> {
    fn default() -> Self {
        Self {
            last_log: None,
            membership: StoredMembershipOf::<C>::default(),
            state: ControlState::default(),
        }
    }
}

/// The latest snapshot built or installed; also what a [`SnapshotStore`] holds, after the
/// [`SNAPSHOT_FORMAT`] byte.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct StoredSnapshot<C: ControlConfig> {
    /// What the snapshot covers.
    meta: SnapshotMetaOf<C>,
    /// [`SNAPSHOT_FORMAT`], then the postcard encoding of [`Applied`].
    data: Vec<u8>,
}

/// The state machine and its latest snapshot, behind one lock.
struct Inner<C: ControlConfig> {
    /// The applied state.
    applied: Applied<C>,
    /// The latest snapshot; `None` until one is built or installed.
    snapshot: Option<StoredSnapshot<C>>,
}

/// What every clone of a [`ControlStateMachine`] shares.
struct Shared<C: ControlConfig> {
    /// The applied state and the latest snapshot.
    inner: Mutex<Inner<C>>,
    /// The state after every applied command, for [`ControlView`].
    published: watch::Sender<Arc<ControlState>>,
    /// Where snapshots are saved; `None` keeps them in memory only.
    store: Option<SnapshotStore>,
    /// Applying waits while this is held ([`ControlStateMachine::stall_apply`]).
    gate: Arc<futures_util::lock::Mutex<()>>,
}

/// openraft's state machine over [`ControlState`]: a cheap, cloneable handle; clones share
/// one state.
///
/// It lives in memory; a restarted node rebuilds it from the last snapshot and the log.
pub struct ControlStateMachine<C: ControlConfig>(Arc<Shared<C>>);

impl<C: ControlConfig> Clone for ControlStateMachine<C> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<C: ControlConfig> Default for ControlStateMachine<C> {
    /// An empty state machine, before any log entry.
    fn default() -> Self {
        Self(Arc::new(Shared {
            inner: Mutex::new(Inner {
                applied: Applied::default(),
                snapshot: None,
            }),
            published: watch::Sender::new(Arc::new(ControlState::default())),
            store: None,
            gate: Arc::default(),
        }))
    }
}

impl<C: ControlConfig> ControlStateMachine<C> {
    /// A state machine that saves every snapshot to `store` before reporting it, starting
    /// from the snapshot saved there, if any.
    ///
    /// Use this whenever the log is purged after snapshots, as openraft does by default:
    /// without it, a restart after a purge loses the state the purged entries built.
    ///
    /// # Errors
    ///
    /// Fails when the saved snapshot cannot be read or decoded.
    pub fn with_store(store: SnapshotStore) -> io::Result<Self> {
        let saved = store
            .load()?
            .map(|bytes| decode::<StoredSnapshot<C>>(&bytes))
            .transpose()?;
        let (applied, snapshot) = match saved {
            Some(snapshot) => (decode_applied::<C>(&snapshot.data)?, Some(snapshot)),
            None => (Applied::default(), None),
        };
        let state = Arc::new(applied.state.clone());

        Ok(Self(Arc::new(Shared {
            inner: Mutex::new(Inner { applied, snapshot }),
            published: watch::Sender::new(state),
            store: Some(store),
            gate: Arc::default(),
        })))
    }

    /// Stop applying log entries until the returned guard drops, as a stuck or slow node
    /// would; for tests of what depends on applying (issue #158). `None` while another
    /// stall holds it.
    #[must_use]
    pub fn stall_apply(&self) -> Option<futures_util::lock::OwnedMutexGuard<()>> {
        self.0.gate.try_lock_owned()
    }

    /// Keep `snapshot` as the latest, saving it to the store first, if there is one.
    fn keep(&self, inner: &mut Inner<C>, snapshot: StoredSnapshot<C>) -> io::Result<()> {
        if let Some(store) = &self.0.store {
            store.save(&encode(&snapshot)?)?;
        }
        inner.snapshot = Some(snapshot);

        Ok(())
    }

    /// The last Raft log entry applied, of any kind; `None` before the first.
    ///
    /// Blank and membership entries advance it, but not the published [`ControlState`],
    /// whose [`ControlState::last_applied`] is the log index of the last command. A view
    /// therefore wakes only when the control-plane state may have changed.
    #[must_use]
    pub fn last_applied(&self) -> Option<LogIdOf<C>> {
        self.lock().applied.last_log.clone()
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
            .expect("control state machine lock poisoned by an earlier panic")
    }

    /// Apply one entry and return its outcome. Only normal entries carry commands; blank and
    /// membership entries succeed.
    fn apply_entry(&self, entry: EntryOf<C>) -> Result<(), Rejection> {
        let mut inner = self.lock();
        let applied = &mut inner.applied;
        applied.last_log = Some(entry.log_id.clone());
        match entry.payload {
            EntryPayload::Blank => Ok(()),
            EntryPayload::Membership(membership) => {
                applied.membership = StoredMembershipOf::<C>::new(Some(entry.log_id), membership);
                Ok(())
            }
            EntryPayload::Normal(command) => {
                let outcome = applied.state.apply(entry.log_id.index, command);
                self.0
                    .published
                    .send_replace(Arc::new(applied.state.clone()));
                outcome
            }
        }
    }
}

impl<C: ControlConfig> ControlView for ControlStateMachine<C> {
    fn current(&self) -> Arc<ControlState> {
        self.0.published.borrow().clone()
    }

    fn applied_past(&self, index: u64) -> BoxFuture<'_, Arc<ControlState>> {
        let mut changes = self.0.published.subscribe();
        Box::pin(async move {
            changes
                .wait_for(|state| state.last_applied() > index)
                .await
                .map(|state| state.clone())
                .expect("the sender lives in self, which this future borrows")
        })
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's traits are async, while this state machine is in memory"
)]
impl<C: ControlConfig> RaftSnapshotBuilder<C> for ControlStateMachine<C> {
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
    reason = "openraft's traits are async, while this state machine is in memory"
)]
impl<C: ControlConfig> RaftStateMachine<C> for ControlStateMachine<C> {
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
        drop(self.0.gate.lock().await);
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
        let applied: Applied<C> = decode_applied(&data)?;
        let state = Arc::new(applied.state.clone());
        let mut inner = self.lock();
        let snapshot = StoredSnapshot {
            meta: meta.clone(),
            data,
        };
        self.keep(&mut inner, snapshot)?;
        inner.applied = applied;
        self.0.published.send_replace(state);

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

/// The [`Applied`] state in `bytes`, written by [`encode`] in this format or an older one.
/// The older formats lack some of the control state's last collections: served versions,
/// incarnations, replicas, assignment Epochs, ephemeral members and code digests. An empty
/// collection is one zero byte, its length, so one zero byte is appended per missing
/// collection.
fn decode_applied<C: ControlConfig>(bytes: &[u8]) -> io::Result<Applied<C>> {
    let missing = match bytes.first() {
        Some(&FORMAT_BEFORE_VERSIONS) => 6,
        Some(&FORMAT_BEFORE_INCARNATIONS) => 5,
        Some(&FORMAT_BEFORE_REPLICAS) => 4,
        Some(&FORMAT_BEFORE_ASSIGNED) => 3,
        Some(&FORMAT_BEFORE_EPHEMERAL) => 2,
        Some(&FORMAT_BEFORE_CODES) => 1,
        _ => return decode(bytes),
    };

    let encoded = bytes.get(1..).unwrap_or_default();
    let mut upgraded = Vec::with_capacity(encoded.len().saturating_add(missing));
    upgraded.extend_from_slice(encoded);
    upgraded.resize(encoded.len().saturating_add(missing), 0);
    postcard::from_bytes(&upgraded).map_err(io::Error::other)
}

/// The value [`encode`] wrote into `bytes`, in this format or an older one, whose
/// encoding of everything but [`Applied`] is the same.
fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    match bytes.split_first() {
        Some((
            &(SNAPSHOT_FORMAT
            | FORMAT_BEFORE_CODES
            | FORMAT_BEFORE_EPHEMERAL
            | FORMAT_BEFORE_ASSIGNED
            | FORMAT_BEFORE_REPLICAS
            | FORMAT_BEFORE_INCARNATIONS
            | FORMAT_BEFORE_VERSIONS),
            encoded,
        )) => postcard::from_bytes(encoded).map_err(io::Error::other),
        other => {
            let format = other.map(|(format, _)| *format);
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("snapshot format {format:?}, expected {SNAPSHOT_FORMAT}"),
            ))
        }
    }
}
