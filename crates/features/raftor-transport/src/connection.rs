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
use tokio::sync::oneshot;

use crate::frame::read_frame;
use crate::frame::write_frame;
use crate::message::Message;
use crate::message::TraceContext;

/// The calls waiting for an answer, by id.
type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Response>>>>;

/// The calling side of a connection. Cheap to clone; clones share the connection.
///
/// A task reads answers and hands each to the call with its id. When the connection ends,
/// every call in flight fails with [`CallError::Unavailable`].
#[derive(Clone)]
pub struct Client {
    /// The write side; one frame at a time.
    writer: Arc<tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>>,
    /// The calls waiting for an answer.
    pending: Pending,
    /// The next call id.
    next_id: Arc<AtomicU64>,
}

impl Client {
    /// The calling side of `stream`; spawns the task that reads its answers on `runtime`.
    pub fn new<S: AsyncRead + AsyncWrite + Send + 'static>(
        stream: S,
        runtime: &dyn Runtime,
    ) -> Self {
        let (reader, writer) = tokio::io::split(stream);
        let pending = Pending::default();
        runtime.spawn(Box::pin(read_answers(reader, pending.clone())));

        Self {
            writer: Arc::new(tokio::sync::Mutex::new(Box::new(writer))),
            pending,
            next_id: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Send `request`, with the caller's `trace` context, and wait for its answer.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the connection fails or ends before the answer
    /// arrives; [`CallError::Transport`] when the request cannot be encoded.
    pub async fn call(
        &self,
        request: Request,
        trace: Option<TraceContext>,
    ) -> Result<Response, CallError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let bytes = Message::Call { id, request, trace }
            .encode()
            .map_err(|error| CallError::Transport(error.to_string()))?;
        let (answer, answered) = oneshot::channel();
        self.lock_pending().insert(id, answer);

        let written = write_frame(&mut *self.writer.lock().await, &bytes).await;
        if let Err(error) = written {
            self.lock_pending().remove(&id);
            tracing::debug!(%error, "sending a call failed");
            return Err(CallError::Unavailable);
        }

        answered.await.map_err(|_| CallError::Unavailable)
    }

    /// The pending calls, locked; a panic elsewhere does not stop answers.
    fn lock_pending(&self) -> std::sync::MutexGuard<'_, HashMap<u64, oneshot::Sender<Response>>> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Hand each answer on `reader` to its call until the connection ends, then fail the rest
/// by dropping their senders.
async fn read_answers<R: AsyncRead + Send>(mut reader: ReadHalf<R>, pending: Pending) {
    loop {
        let frame = match read_frame(&mut reader).await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(error) => {
                tracing::debug!(%error, "reading answers failed");
                break;
            }
        };

        match Message::decode(&frame) {
            Ok(Message::Answer { id, response }) => {
                let waiting = pending
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&id);
                if let Some(waiting) = waiting
                    && waiting.send(response).is_err()
                {
                    tracing::trace!(id, "the caller gave up before its answer arrived");
                }
            }
            Ok(Message::Call { .. }) => tracing::debug!("a call arrived on the calling side"),
            Err(error) => {
                tracing::debug!(%error, "an answer did not decode");
                break;
            }
        }
    }

    pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
}

/// What the receiving side runs for each call: the request and its caller's trace
/// context, to the answer.
pub type Handler =
    Arc<dyn Fn(Request, Option<TraceContext>) -> BoxFuture<'static, Response> + Send + Sync>;

/// Serve the calls arriving on `stream` with `handler`, each on its own task of `runtime`,
/// so a slow call does not hold up the ones behind it. Returns when the peer closes the
/// stream.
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
    while let Some(frame) = read_frame(&mut reader).await? {
        let message = Message::decode(&frame)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        let Message::Call { id, request, trace } = message else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "an answer arrived as a call",
            ));
        };

        runtime.spawn(Box::pin(answer(
            id,
            handler(request, trace),
            writer.clone(),
        )));
    }

    Ok(())
}

/// Wait for `response` and write it as the answer to call `id`.
async fn answer<S: AsyncWrite>(
    id: u64,
    response: BoxFuture<'static, Response>,
    writer: Arc<tokio::sync::Mutex<WriteHalf<S>>>,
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
}
