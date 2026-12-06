//! Pipelined connections: many calls in flight on one stream, answered in any order.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_rt::Runtime;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadHalf;
use tokio::io::WriteHalf;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::oneshot;

use crate::frame::read_frame;
use crate::frame::write_frame;
use crate::message::Message;
use crate::message::TraceContext;

/// The most calls one connection runs at once on the receiving side. Past it, [`serve`]
/// stops reading until a call finishes, so a fast sender cannot spawn without bound.
pub const MAX_IN_FLIGHT: usize = 1024;

/// The calls waiting for an answer on one connection.
#[derive(Default)]
struct Waiting {
    /// The answer channels, by call id.
    calls: HashMap<u64, oneshot::Sender<Response>>,
    /// Whether the connection ended; no call may wait any more.
    closed: bool,
}

/// [`Waiting`], shared by the callers and the task that reads answers.
type Pending = Arc<Mutex<Waiting>>;

/// Lock `pending`; a panic elsewhere does not stop answers.
fn lock(pending: &Pending) -> std::sync::MutexGuard<'_, Waiting> {
    pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the clones of one [`Client`] share. Dropping it, with the last clone, stops the
/// task that reads answers, which closes the stream.
struct Shared {
    /// The write side; one frame at a time.
    writer: tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    /// The calls waiting for an answer.
    pending: Pending,
    /// The next call id.
    next_id: AtomicU64,
    /// Held only to be dropped: that tells the reading task to stop.
    _stop: oneshot::Sender<()>,
}

/// The calling side of a connection. Cheap to clone; clones share the connection, which
/// closes when the last clone drops.
///
/// A task reads answers and hands each to the call with its id. When the connection ends,
/// every call in flight, and every later call, fails with [`CallError::Unavailable`].
#[derive(Clone)]
pub struct Client {
    /// The connection.
    shared: Arc<Shared>,
}

impl Client {
    /// The calling side of `stream`; spawns the task that reads its answers on `runtime`.
    pub fn new<S: AsyncRead + AsyncWrite + Send + 'static>(
        stream: S,
        runtime: &dyn Runtime,
    ) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        let pending = Pending::default();
        let (stop, stopped) = oneshot::channel();
        runtime.spawn(Box::pin(read_answers(reader, pending.clone(), stopped)));

        let shared = Shared {
            writer: tokio::sync::Mutex::new(Box::new(writer)),
            pending,
            next_id: AtomicU64::new(0),
            _stop: stop,
        };
        Self {
            shared: Arc::new(shared),
        }
    }

    /// Whether `other` is a clone of this client, on the same connection.
    #[must_use]
    pub fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
    }

    /// Send `request`, with the caller's `trace` context, and wait for its answer.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the connection has ended, or fails or ends before
    /// the answer arrives; [`CallError::Transport`] when the request cannot be encoded.
    pub async fn call(
        &self,
        request: Request,
        trace: Option<TraceContext>,
    ) -> Result<Response, CallError> {
        let shared = &self.shared;
        let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
        let bytes = Message::Call { id, request, trace }
            .encode()
            .map_err(|error| CallError::Transport(error.to_string()))?;
        let (answer, answered) = oneshot::channel();
        {
            let mut waiting = lock(&shared.pending);
            if waiting.closed {
                return Err(CallError::Unavailable);
            }
            waiting.calls.insert(id, answer);
        }

        let written = write_frame(&mut *shared.writer.lock().await, &bytes).await;
        if let Err(error) = written {
            lock(&shared.pending).calls.remove(&id);
            tracing::debug!(%error, "sending a call failed");
            return Err(CallError::Unavailable);
        }

        answered.await.map_err(|_| CallError::Unavailable)
    }
}

/// Hand each answer on `reader` to its call until the connection ends or `stop` fires,
/// then fail the calls still waiting and refuse new ones.
async fn read_answers<R: AsyncRead + Send>(
    mut reader: ReadHalf<R>,
    pending: Pending,
    mut stop: oneshot::Receiver<()>,
) {
    loop {
        let frame = tokio::select! {
            _ = &mut stop => break,
            frame = read_frame(&mut reader) => frame,
        };
        let frame = match frame {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(error) => {
                tracing::debug!(%error, "reading answers failed");
                break;
            }
        };

        match Message::decode(&frame) {
            Ok(Message::Answer { id, response }) => deliver(&pending, id, response),
            Ok(Message::Call { .. }) => tracing::debug!("a call arrived on the calling side"),
            Err(error) => {
                tracing::debug!(%error, "an answer did not decode");
                break;
            }
        }
    }

    let mut waiting = lock(&pending);
    waiting.closed = true;
    waiting.calls.clear();
}

/// Hand `response` to the call `id`, if it still waits.
fn deliver(pending: &Pending, id: u64, response: Response) {
    let waiting = lock(pending).calls.remove(&id);
    if let Some(waiting) = waiting
        && waiting.send(response).is_err()
    {
        tracing::trace!(id, "the caller gave up before its answer arrived");
    }
}

/// What the receiving side runs for each call: the request and its caller's trace
/// context, to the answer.
pub type Handler =
    Arc<dyn Fn(Request, Option<TraceContext>) -> BoxFuture<'static, Response> + Send + Sync>;

/// Serve the calls arriving on `stream` with `handler`, each on its own task of `runtime`,
/// so a slow call does not hold up the ones behind it, and at most [`MAX_IN_FLIGHT`] at
/// once. Returns when the peer closes the stream.
///
/// # Errors
///
/// Fails when the stream fails or a frame does not decode as a call; the connection ends.
pub async fn serve<S: AsyncRead + AsyncWrite + Send + 'static>(
    stream: S,
    handler: Handler,
    runtime: &dyn Runtime,
) -> io::Result<()> {
    let (mut reader, writer) = tokio::io::split(stream);
    let writer = Arc::new(tokio::sync::Mutex::new(writer));
    let slots = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    while let Some(frame) = read_frame(&mut reader).await? {
        let message = Message::decode(&frame)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let Message::Call { id, request, trace } = message else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "an answer arrived as a call",
            ));
        };

        let slot = slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| io::Error::other("the call slots closed"))?;
        let response = handler(request, trace);
        runtime.spawn(Box::pin(answer(id, response, writer.clone(), slot)));
    }

    Ok(())
}

/// Wait for `response` and write it as the answer to call `id`, then free `slot`.
async fn answer<S: AsyncWrite>(
    id: u64,
    response: BoxFuture<'static, Response>,
    writer: Arc<tokio::sync::Mutex<WriteHalf<S>>>,
    slot: OwnedSemaphorePermit,
) {
    let response = response.await;
    let bytes = match (Message::Answer { id, response }).encode() {
        Ok(bytes) => bytes,
        Err(error) => {
            tracing::warn!(%error, "an answer did not encode");
            return;
        }
    };

    if let Err(error) = write_frame(&mut *writer.lock().await, &bytes).await {
        tracing::debug!(%error, "writing an answer failed");
    }
    drop(slot);
}
