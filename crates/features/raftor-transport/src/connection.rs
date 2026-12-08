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

/// How the frames of one kind of connection carry calls and answers: between members
/// ([`Members`]), or between a client and a gateway.
pub trait Exchange: Send + Sync + 'static {
    /// What a call carries.
    type Call: Send + 'static;
    /// What its answer carries.
    type Answer: Send + 'static;

    /// The frame of call `id`.
    ///
    /// # Errors
    ///
    /// Why `call` cannot be encoded.
    fn encode_call(id: u64, call: Self::Call) -> Result<Vec<u8>, String>;

    /// The id and call in `frame`.
    ///
    /// # Errors
    ///
    /// Why `frame` holds no call.
    fn decode_call(frame: &[u8]) -> Result<(u64, Self::Call), String>;

    /// The frame of the answer to call `id`.
    ///
    /// # Errors
    ///
    /// Why `answer` cannot be encoded.
    fn encode_answer(id: u64, answer: Self::Answer) -> Result<Vec<u8>, String>;

    /// The id and answer in `frame`.
    ///
    /// # Errors
    ///
    /// Why `frame` holds no answer.
    fn decode_answer(frame: &[u8]) -> Result<(u64, Self::Answer), String>;
}

/// The connections between members: [`Message`]s, a request with its caller's trace
/// context, answered with a [`Response`].
pub struct Members;

impl Exchange for Members {
    type Call = (Request, Option<TraceContext>);
    type Answer = Response;

    fn encode_call(id: u64, (request, trace): Self::Call) -> Result<Vec<u8>, String> {
        Message::Call { id, request, trace }
            .encode()
            .map_err(|error| error.to_string())
    }

    fn decode_call(frame: &[u8]) -> Result<(u64, Self::Call), String> {
        match Message::decode(frame).map_err(|error| error.to_string())? {
            Message::Call { id, request, trace } => Ok((id, (request, trace))),
            Message::Answer { .. } => Err("an answer arrived as a call".to_owned()),
        }
    }

    fn encode_answer(id: u64, response: Self::Answer) -> Result<Vec<u8>, String> {
        Message::Answer { id, response }
            .encode()
            .map_err(|error| error.to_string())
    }

    fn decode_answer(frame: &[u8]) -> Result<(u64, Self::Answer), String> {
        match Message::decode(frame).map_err(|error| error.to_string())? {
            Message::Answer { id, response } => Ok((id, response)),
            Message::Call { .. } => Err("a call arrived on the calling side".to_owned()),
        }
    }
}

/// The calls waiting for an answer on one connection.
struct Waiting<A> {
    /// The answer channels, by call id.
    calls: HashMap<u64, oneshot::Sender<A>>,
    /// Whether the connection ended; no call may wait any more.
    closed: bool,
}

impl<A> Default for Waiting<A> {
    fn default() -> Self {
        Self {
            calls: HashMap::new(),
            closed: false,
        }
    }
}

/// [`Waiting`], shared by the callers and the task that reads answers.
type Pending<A> = Arc<Mutex<Waiting<A>>>;

/// Lock `pending`; a panic elsewhere does not stop answers.
fn lock<A>(pending: &Pending<A>) -> std::sync::MutexGuard<'_, Waiting<A>> {
    pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the clones of one [`Client`] share. Dropping it, with the last clone, stops the
/// task that reads answers, which closes the stream.
struct Shared<E: Exchange> {
    /// The write side; one frame at a time.
    writer: tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    /// The calls waiting for an answer.
    pending: Pending<E::Answer>,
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
pub struct Client<E: Exchange = Members> {
    /// The connection.
    inner: Inner<E>,
}

impl<E: Exchange> Clone for Client<E> {
    fn clone(&self) -> Self {
        Self {
            inner: match &self.inner {
                Inner::Pipelined(shared) => Inner::Pipelined(Arc::clone(shared)),
                Inner::PerCall(streams) => Inner::PerCall(Arc::clone(streams)),
            },
        }
    }
}

/// The connection of a [`Client`].
enum Inner<E: Exchange> {
    /// One stream, which every call shares.
    Pipelined(Arc<Shared<E>>),
    /// Many streams, one per call.
    PerCall(Arc<dyn Streams>),
}

impl<E: Exchange> Client<E> {
    /// The calling side of `stream`; spawns the task that reads its answers on `runtime`.
    pub fn new<S: AsyncRead + AsyncWrite + Send + 'static>(
        stream: S,
        runtime: &dyn Runtime,
    ) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        let pending = Pending::default();
        let (stop, stopped) = oneshot::channel();
        runtime.spawn(Box::pin(read_answers::<E, S>(
            reader,
            pending.clone(),
            stopped,
        )));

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

    /// Send `call` and wait for its answer.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the connection has ended, or fails or ends before
    /// the answer arrives; [`CallError::Transport`] when the call cannot be encoded.
    pub async fn exchange(&self, call: E::Call) -> Result<E::Answer, CallError> {
        match &self.inner {
            Inner::Pipelined(shared) => call_pipelined(shared, call).await,
            Inner::PerCall(streams) => call_on_own_stream::<E>(&**streams, call).await,
        }
    }
}

impl Client<Members> {
    /// Send `request`, with the caller's `trace` context, and wait for its answer.
    ///
    /// # Errors
    ///
    /// As [`Client::exchange`].
    pub async fn call(
        &self,
        request: Request,
        trace: Option<TraceContext>,
    ) -> Result<Response, CallError> {
        self.exchange((request, trace)).await
    }
}

/// Send `call` on the stream that `shared` writes to, and wait for the task that reads
/// answers to hand over the one with its id.
///
/// # Errors
///
/// As [`Client::exchange`].
async fn call_pipelined<E: Exchange>(
    shared: &Shared<E>,
    call: E::Call,
) -> Result<E::Answer, CallError> {
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    let bytes = E::encode_call(id, call).map_err(CallError::Transport)?;
    let (answer, answered) = oneshot::channel();
    {
        let mut waiting = lock(&shared.pending);
        if waiting.closed {
            return Err(CallError::Unavailable);
        }
        waiting.calls.insert(id, answer);
    }
    let _waiting = Waits { shared, id };

    let written = write_frame(&mut *shared.writer.lock().await, &bytes).await;
    if let Err(error) = written {
        tracing::debug!(%error, "sending a call failed");
        return Err(CallError::Unavailable);
    }

    answered.await.map_err(|_| CallError::Unavailable)
}

/// A call waiting for its answer on a pipelined connection. Dropping it, once the answer
/// came, or the write failed, or the caller stopped waiting, removes the call's entry, so
/// a call whose answer never comes does not stay for the life of the connection.
struct Waits<'a, E: Exchange> {
    /// The connection the call was sent on.
    shared: &'a Shared<E>,
    /// The call's id.
    id: u64,
}

impl<E: Exchange> Drop for Waits<'_, E> {
    fn drop(&mut self) {
        lock(&self.shared.pending).calls.remove(&self.id);
    }
}

/// Open a stream on `streams`, send `call` on it, close its sending side, and read the
/// answer.
///
/// # Errors
///
/// As [`Client::exchange`].
async fn call_on_own_stream<E: Exchange>(
    streams: &dyn Streams,
    call: E::Call,
) -> Result<E::Answer, CallError> {
    let bytes = E::encode_call(0, call).map_err(CallError::Transport)?;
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
    E::decode_answer(&frame)
        .map(|(_, answer)| answer)
        .map_err(CallError::Transport)
}

/// Hand each answer on `reader` to its call until the connection ends or `stop` fires,
/// then fail the calls still waiting and refuse new ones.
async fn read_answers<E: Exchange, R: AsyncRead + Send>(
    mut reader: ReadHalf<R>,
    pending: Pending<E::Answer>,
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

        match E::decode_answer(&frame) {
            Ok((id, answer)) => deliver(&pending, id, answer),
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

/// Hand `answer` to the call `id`, if it still waits.
fn deliver<A>(pending: &Pending<A>, id: u64, answer: A) {
    let waiting = lock(pending).calls.remove(&id);
    if let Some(waiting) = waiting
        && waiting.send(answer).is_err()
    {
        tracing::trace!(id, "the caller gave up before its answer arrived");
    }
}

/// What the receiving side runs for each call: the request and its caller's trace
/// context, to the answer.
pub type Handler =
    Arc<dyn Fn(Request, Option<TraceContext>) -> BoxFuture<'static, Response> + Send + Sync>;

/// What the receiving side of an [`Exchange`] runs for each call, to its answer.
pub type Serves<E> =
    Arc<dyn Fn(<E as Exchange>::Call) -> BoxFuture<'static, <E as Exchange>::Answer> + Send + Sync>;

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
    let serves: Serves<Members> = Arc::new(move |(request, trace)| handler(request, trace));
    serve_exchange::<Members, S>(stream, serves, runtime, MAX_IN_FLIGHT).await
}

/// Serve the calls of exchange `E` arriving on `stream` with `serves`, as [`serve`] does,
/// at most `in_flight` at once.
///
/// # Errors
///
/// As [`serve`].
pub async fn serve_exchange<E: Exchange, S: AsyncRead + AsyncWrite + Send + 'static>(
    stream: S,
    serves: Serves<E>,
    runtime: &dyn Runtime,
    in_flight: usize,
) -> io::Result<()> {
    let (mut reader, writer) = tokio::io::split(stream);
    let writer = Arc::new(tokio::sync::Mutex::new(writer));
    let slots = Arc::new(Semaphore::new(in_flight));
    while let Some(frame) = read_frame(&mut reader).await? {
        let (id, call) = E::decode_call(&frame)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let slot = slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| io::Error::other("the call slots closed"))?;
        let answered = serves(call);
        runtime.spawn(Box::pin(answer::<E, S>(id, answered, writer.clone(), slot)));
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

/// Wait for `answered` and write it as the answer to call `id`, then free `slot`.
async fn answer<E: Exchange, S: AsyncWrite>(
    id: u64,
    answered: BoxFuture<'static, E::Answer>,
    writer: Arc<tokio::sync::Mutex<WriteHalf<S>>>,
    slot: OwnedSemaphorePermit,
) {
    let bytes = match E::encode_answer(id, answered.await) {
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

#[cfg(test)]
mod tests {
    //! The bookkeeping of calls in flight.

    use std::time::Duration;

    use raftor_domain::GrainId;
    use raftor_domain::GrainKey;
    use raftor_domain::GrainTypeId;
    use raftor_domain::InterfaceId;
    use raftor_domain::MethodId;
    use raftor_rt::TokioRuntime;

    use super::*;
    use crate::gateway::ClientCall;
    use crate::gateway::Gateway;

    /// A call whose caller stops waiting leaves no entry behind, though no answer came.
    #[tokio::test]
    async fn a_call_given_up_leaves_nothing() {
        let runtime = TokioRuntime::new();
        let (ours, _silent) = tokio::io::duplex(1 << 16);
        let client = Client::<Gateway>::new(ours, &runtime);
        let Inner::Pipelined(shared) = &client.inner else {
            unreachable!("a client of one stream pipelines");
        };

        let call = ClientCall {
            grain: GrainId::new(GrainTypeId(1), GrainKey::from_canonical(vec![1])),
            interface: InterfaceId(1),
            version: 1,
            method: MethodId(1),
            args: Vec::new(),
            timeout: Duration::from_secs(1),
            trace: None,
        };
        tokio::select! {
            _ = client.exchange(call) => unreachable!("nobody answers"),
            () = runtime.sleep(Duration::from_millis(20)) => {}
        }

        assert!(lock(&shared.pending).calls.is_empty());
    }
}
