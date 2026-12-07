//! Pipelined connections: many calls in flight on one stream, answered in any order. On a
//! connection that carries many streams, such as QUIC's, each call takes a stream of its
//! own instead ([`Client::per_call`], [`serve_streams`]), so a lost packet holds up only
//! its own call.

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
use raftor_rt::RuntimeRef;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt as _;
use tokio::io::ReadHalf;
use tokio::io::WriteHalf;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::oneshot;

use crate::frame::read_frame;
use crate::frame::write_frame;
use crate::message::Message;
use crate::message::TraceContext;
use crate::security::Stream;

/// A connection that carries many streams, such as a QUIC connection: the calling side
/// opens one per call, the receiving side serves each the peer opens.
pub trait Streams: Send + Sync {
    /// Open a stream; the peer sees it once something is written to it.
    ///
    /// # Errors
    ///
    /// Fails once the connection has ended.
    fn open(&self) -> BoxFuture<'static, io::Result<Box<dyn Stream>>>;

    /// The next stream the peer opens; `None` once either side closed the connection on
    /// purpose.
    ///
    /// # Errors
    ///
    /// Fails when the connection fails otherwise, such as when it times out or is reset.
    fn accept(&self) -> BoxFuture<'static, io::Result<Option<Box<dyn Stream>>>>;
}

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
/// On one stream ([`Client::new`]), a task reads answers and hands each to the call with
/// its id. When the connection ends, every call in flight, and every later call, fails
/// with [`CallError::Unavailable`].
#[derive(Clone)]
pub struct Client {
    /// The connection.
    inner: Inner,
}

/// The connection of a [`Client`].
#[derive(Clone)]
enum Inner {
    /// One stream, which every call shares.
    Pipelined(Arc<Shared>),
    /// Many streams, one per call.
    PerCall(Arc<dyn Streams>),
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
            inner: Inner::Pipelined(Arc::new(shared)),
        }
    }

    /// The calling side of `streams`: each call opens a stream of its own, sends its
    /// request, and reads the answer on it. The peer serves them with [`serve_streams`].
    #[must_use]
    pub fn per_call(streams: Arc<dyn Streams>) -> Self {
        Self {
            inner: Inner::PerCall(streams),
        }
    }

    /// Whether `other` is a clone of this client, on the same connection.
    #[must_use]
    pub fn same(&self, other: &Self) -> bool {
        match (&self.inner, &other.inner) {
            (Inner::Pipelined(this), Inner::Pipelined(other)) => Arc::ptr_eq(this, other),
            (Inner::PerCall(this), Inner::PerCall(other)) => Arc::ptr_eq(this, other),
            _ => false,
        }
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
        match &self.inner {
            Inner::Pipelined(shared) => call_pipelined(shared, request, trace).await,
            Inner::PerCall(streams) => call_on_own_stream(&**streams, request, trace).await,
        }
    }
}

/// Send `request` on the stream that `shared` writes to, and wait for the task that reads
/// answers to hand over the one with its id.
///
/// # Errors
///
/// As [`Client::call`].
async fn call_pipelined(
    shared: &Shared,
    request: Request,
    trace: Option<TraceContext>,
) -> Result<Response, CallError> {
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    let bytes = encode_call(id, request, trace)?;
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

/// Open a stream on `streams`, send `request` on it, close its sending side, and read the
/// answer.
///
/// # Errors
///
/// As [`Client::call`].
async fn call_on_own_stream(
    streams: &dyn Streams,
    request: Request,
    trace: Option<TraceContext>,
) -> Result<Response, CallError> {
    let bytes = encode_call(0, request, trace)?;
    let unavailable = |error: io::Error| {
        tracing::debug!(%error, "a call on its own stream failed");
        CallError::Unavailable
    };
    let mut stream = streams.open().await.map_err(unavailable)?;
    write_frame(&mut stream, &bytes)
        .await
        .map_err(unavailable)?;
    stream.shutdown().await.map_err(unavailable)?;

    let frame = read_frame(&mut stream)
        .await
        .map_err(unavailable)?
        .ok_or(CallError::Unavailable)?;
    match Message::decode(&frame) {
        Ok(Message::Answer { response, .. }) => Ok(response),
        Ok(Message::Call { .. }) => Err(CallError::Transport("a call came back".to_owned())),
        Err(error) => Err(CallError::Transport(error.to_string())),
    }
}

/// The frame of call `id`.
///
/// # Errors
///
/// [`CallError::Transport`] when the request cannot be encoded.
fn encode_call(
    id: u64,
    request: Request,
    trace: Option<TraceContext>,
) -> Result<Vec<u8>, CallError> {
    Message::Call { id, request, trace }
        .encode()
        .map_err(|error| CallError::Transport(error.to_string()))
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

/// Serve every stream the peer opens on `streams` as [`serve`] serves one, each on its
/// own task of `runtime`. Returns when the peer closes the connection. How many streams
/// run at once is the connection's to bound, as QUIC does.
///
/// # Errors
///
/// Fails when the connection fails.
pub async fn serve_streams(
    streams: Arc<dyn Streams>,
    handler: Handler,
    runtime: RuntimeRef,
) -> io::Result<()> {
    while let Some(stream) = streams.accept().await? {
        let (handler, inner) = (handler.clone(), Arc::clone(&runtime));
        runtime.spawn(Box::pin(async move {
            if let Err(error) = serve(stream, handler, &*inner).await {
                tracing::debug!(%error, "a call stream failed");
            }
        }));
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
