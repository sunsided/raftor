//! [`Flusher`]: makes appended log entries durable on one long-lived thread.

use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::thread::JoinHandle;

use fjall::Database;
use fjall::PersistMode;
use openraft::RaftTypeConfig;
use openraft::storage::IOFlushed;

/// Syncs a database's journal on its own thread and then completes the appends waiting
/// for it, in the order they were submitted.
///
/// One sync persists every write committed before it, so the thread drains all pending
/// callbacks, syncs once and completes them together. The thread starts with the first
/// flush, so a store that never appends never starts one. Clones share the thread; when
/// the last one drops, it closes the channel and waits for the thread to complete the
/// callbacks already submitted and exit, so the thread no longer holds the database.
pub(crate) struct Flusher<C>
where
    C: RaftTypeConfig,
{
    /// The database and the thread, shared by every clone.
    shared: Arc<Shared<C>>,
}

/// What every clone of a [`Flusher`] shares.
struct Shared<C>
where
    C: RaftTypeConfig,
{
    /// The database the thread syncs.
    db: Database,

    /// The running thread; `None` until the first flush.
    thread: Mutex<Option<Thread<C>>>,
}

/// The flusher's thread and the channel that feeds it; dropping it stops the thread.
struct Thread<C>
where
    C: RaftTypeConfig,
{
    /// Hands the callbacks of committed appends to the thread; `None` only while dropping.
    pending: Option<Sender<IOFlushed<C>>>,

    /// The thread, joined on drop.
    handle: Option<JoinHandle<()>>,
}

impl<C> Clone for Flusher<C>
where
    C: RaftTypeConfig,
{
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<C> Flusher<C>
where
    C: RaftTypeConfig,
{
    /// A flusher of `db`, whose thread starts with the first flush.
    pub(crate) fn new(db: Database) -> Self {
        Self {
            shared: Arc::new(Shared {
                db,
                thread: Mutex::new(None),
            }),
        }
    }

    /// Complete `callback` once every write committed so far is durable.
    pub(crate) fn flush(&self, callback: IOFlushed<C>) {
        let Ok(mut thread) = self.shared.thread.lock() else {
            return callback
                .io_completed(Err(io::Error::other("the log flusher lock is poisoned")));
        };
        if thread.is_none() {
            match Thread::spawn(self.shared.db.clone()) {
                Ok(started) => *thread = Some(started),
                Err(e) => return callback.io_completed(Err(e)),
            }
        }

        let unsent = match thread.as_ref().and_then(|thread| thread.pending.as_ref()) {
            Some(pending) => pending.send(callback).err().map(|mpsc::SendError(cb)| cb),
            None => Some(callback),
        };
        if let Some(callback) = unsent {
            callback.io_completed(Err(io::Error::other("the log flusher thread is gone")));
        }
    }
}

impl<C> Thread<C>
where
    C: RaftTypeConfig,
{
    /// Start the thread that syncs `db`.
    ///
    /// # Errors
    ///
    /// Fails when the operating system cannot start the thread.
    fn spawn(db: Database) -> io::Result<Self> {
        let (pending, queue) = mpsc::channel();
        let handle = std::thread::Builder::new()
            .name("raft-log-flush".to_owned())
            .spawn(move || run(&db, &queue))?;

        Ok(Self {
            pending: Some(pending),
            handle: Some(handle),
        })
    }
}

impl<C> Drop for Thread<C>
where
    C: RaftTypeConfig,
{
    fn drop(&mut self) {
        // Closing the channel ends the thread's loop once the queued callbacks are completed.
        self.pending = None;
        if let Some(handle) = self.handle.take()
            && handle.join().is_err()
        {
            tracing::error!("the raft log flusher thread panicked");
        }
    }
}

/// Sync `db` for the callbacks in `queue` until every sender is dropped.
fn run<C>(db: &Database, queue: &Receiver<IOFlushed<C>>)
where
    C: RaftTypeConfig,
{
    while let Ok(first) = queue.recv() {
        // Every callback was sent after its batch was committed, so one sync covers them all.
        // No cap: the callbacks already sit in the channel, so a cap would add syncs and save
        // no memory.
        let callbacks: Vec<_> = std::iter::once(first).chain(queue.try_iter()).collect();
        let res = db.persist(PersistMode::SyncAll).map_err(io::Error::other);
        for callback in callbacks {
            let res = match &res {
                Ok(()) => Ok(()),
                Err(e) => Err(io::Error::new(e.kind(), e.to_string())),
            };
            callback.io_completed(res);
        }
    }
}
