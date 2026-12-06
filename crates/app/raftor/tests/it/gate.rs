//! The output gate: replies of state-changing turns wait for the commit (ADR 0004).

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use raftor::CallError;
use raftor::Epoch;
use raftor::Etag;
use raftor::ExclusiveContext;
use raftor::GrainId;
use raftor::GrainStorage;
use raftor::MemoryStorage;
use raftor::SharedContext;
use raftor::StorageError;
use raftor::Stored;
use tokio::sync::Semaphore;

use crate::support::node;
use crate::support::settle;

/// The persisted value of a [`Cell`].
#[derive(Default, raftor::Message)]
pub struct CellState {
    /// The value.
    #[id(1)]
    value: u64,
}

/// A grain holding one number.
#[derive(Default)]
pub struct Cell;

#[raftor::grain(type_id = 20, state = CellState)]
impl Cell {
    /// Stage `value`; committed when the turn ends.
    #[method(id = 1)]
    fn set(&mut self, ctx: &mut ExclusiveContext<'_, Self>, value: u64) -> u64 {
        ctx.state_mut().value = value;
        value
    }

    /// Stage `first` and commit it, then stage `second`.
    #[method(id = 2)]
    async fn set_twice(
        &mut self,
        ctx: &mut ExclusiveContext<'_, Self>,
        first: u64,
        second: u64,
    ) -> Result<(), CallError> {
        ctx.state_mut().value = first;
        ctx.persist().await?;
        ctx.state_mut().value = second;
        Ok(())
    }

    /// The committed value.
    #[method(id = 3)]
    fn get(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().value
    }
}

/// Memory storage whose writes wait for a permit and can be made to fail.
struct GatedStorage {
    /// Where records end up.
    inner: MemoryStorage,
    /// One permit per write allowed to complete.
    permits: Semaphore,
    /// Writes that started.
    started: AtomicUsize,
    /// Fail every write instead of storing it.
    fail: AtomicBool,
}

impl Default for GatedStorage {
    /// No permits: every write waits.
    fn default() -> Self {
        Self {
            inner: MemoryStorage::new(),
            permits: Semaphore::new(0),
            started: AtomicUsize::new(0),
            fail: AtomicBool::new(false),
        }
    }
}

impl GrainStorage for GatedStorage {
    fn read<'a>(
        &'a self,
        id: &'a GrainId,
    ) -> raftor::BoxFuture<'a, Result<Option<Stored>, StorageError>> {
        self.inner.read(id)
    }

    fn write<'a>(
        &'a self,
        id: &'a GrainId,
        data: Vec<u8>,
        expected: Option<Etag>,
        epoch: Epoch,
    ) -> raftor::BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.permits
                .acquire()
                .await
                .expect("the test never closes the semaphore")
                .forget();
            if self.fail.load(Ordering::SeqCst) {
                return Err(StorageError::Unavailable("injected".into()));
            }
            self.inner.write(id, data, expected, epoch).await
        })
    }

    fn clear<'a>(
        &'a self,
        id: &'a GrainId,
        expected: Etag,
    ) -> raftor::BoxFuture<'a, Result<(), StorageError>> {
        self.inner.clear(id, expected)
    }
}

/// A reply is held while its turn's commit is in flight and released when it succeeds.
#[tokio::test(start_paused = true)]
async fn reply_waits_for_commit() {
    let storage = Arc::new(GatedStorage::default());
    // No deadline: the test holds the commit for longer than the default call timeout.
    let node = node()
        .config(raftor::Config {
            idle_timeout: Duration::from_secs(10),
            call_timeout: Duration::MAX,
            ..raftor::Config::default()
        })
        .storage(storage.clone())
        .grain::<Cell>()
        .build();
    let cell: CellRef = node.get(1);

    let mut set = tokio::spawn(cell.set(7));
    settle().await;

    assert_eq!(storage.started.load(Ordering::SeqCst), 1, "commit started");
    assert!(
        tokio::time::timeout(Duration::from_mins(1), &mut set)
            .await
            .is_err(),
        "reply released before the commit finished"
    );

    storage.permits.add_permits(1);

    assert_eq!(set.await.unwrap(), Ok(7));
    assert_eq!(cell.get().await, Ok(7));
}

/// `persist` commits mid-turn; the end of the turn commits again.
#[tokio::test(start_paused = true)]
async fn persist_commits_early() {
    let storage = Arc::new(GatedStorage::default());
    storage.permits.add_permits(2);
    let node = node().storage(storage.clone()).grain::<Cell>().build();
    let cell: CellRef = node.get(1);

    assert_eq!(cell.set_twice(1, 2).await, Ok(()));
    assert_eq!(storage.started.load(Ordering::SeqCst), 2);
    assert_eq!(cell.get().await, Ok(2));
}

/// A failed commit turns the reply into `Poisoned`, and the next call sees the last
/// committed state instead of the staged one.
#[tokio::test(start_paused = true)]
async fn failed_commit_poisons() {
    let storage = Arc::new(GatedStorage::default());
    storage.permits.add_permits(10);
    let node = node().storage(storage.clone()).grain::<Cell>().build();
    let cell: CellRef = node.get(1);
    cell.set(1).await.unwrap();

    storage.fail.store(true, Ordering::SeqCst);

    assert_eq!(cell.set(2).await, Err(CallError::Poisoned));
    assert_eq!(cell.get().await, Ok(1), "staged write was discarded");
}

/// Like [`Cell`], with the output gate off.
#[derive(Default)]
pub struct EagerCell;

#[raftor::grain(type_id = 21, state = CellState, unconfirmed)]
impl EagerCell {
    /// Stage `value`; committed when the turn ends.
    #[method(id = 1)]
    fn set(&mut self, ctx: &mut ExclusiveContext<'_, Self>, value: u64) -> u64 {
        ctx.state_mut().value = value;
        value
    }
}

/// An `unconfirmed` grain's reply is not held: it arrives while the commit is in flight.
#[tokio::test(start_paused = true)]
async fn unconfirmed_reply_is_not_held() {
    let storage = Arc::new(GatedStorage::default());
    let node = node().storage(storage.clone()).grain::<EagerCell>().build();
    let cell: EagerCellRef = node.get(1);

    let set = tokio::spawn(cell.set(7));
    settle().await;

    assert_eq!(storage.started.load(Ordering::SeqCst), 1, "commit started");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), set)
            .await
            .expect("reply released before the commit finished")
            .expect("call task"),
        Ok(7)
    );
    storage.permits.add_permits(1);
}
