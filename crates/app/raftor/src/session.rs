//! [`Session`]: a mailbox through which grains push messages to a client (issue #190,
//! ADR 0018).
//!
//! A gateway answers calls only, so a client cannot be called. Instead it holds a
//! session: grains [`push`](SessionRef::push) messages to it, and the client long-polls it
//! with [`poll`](SessionRef::poll), which waits up to [`POLL_WAIT`] for a message. Both are
//! shared turns over an in-memory queue, so a push runs while a poll waits, and wakes it.
//!
//! - **Placement:** `prefer_local`, so a session lives on the node that first calls it.
//!   The client polls first, before it hands out the session's key, so its session lives
//!   on its gateway's node.
//! - **Delivery:** each message has a sequence number. A poll names the last one the
//!   client received, and only those are dropped, so a poll whose reply is lost loses
//!   nothing: the next poll gets the same messages again.
//! - **Bounds:** at most [`SESSION_QUEUE`] messages wait; a push past it drops the
//!   oldest, and the next batch reports how many were dropped.
//! - **Expiry:** a push to a session not polled within [`SESSION_EXPIRY`], or never
//!   polled, is refused and empties the queue, so a vanished client keeps no messages.
//!
//! - **Idle:** a session is an activation, deactivated after the node's idle timeout
//!   counted from a poll's start, and its queue goes with it. Keep the idle timeout well
//!   above [`POLL_WAIT`]; the default (15 minutes) is.
//!
//! - **Keys:** any caller that knows a session's key can push to it or poll it, so use a
//!   key no one can guess, such as a random one the client draws.
//!
//! Every node of a cluster registers it with `.grain::<Session>()`; clients only call it.
//! It takes the grain type id and interface id `0xFFFF_FF00` ([`SESSION_TYPE_ID`]); an
//! application grain type must not use them, or registering both panics.

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;

use raftor_codec::Bytes;
use raftor_rt::Instant;
use tokio::sync::Notify;

use crate::SharedContext;

/// The grain type id, and interface id, that [`Session`] reserves.
pub const SESSION_TYPE_ID: u32 = 0xFFFF_FF00;

/// How long a poll waits for a message before it returns an empty batch. Under the
/// default call timeout (30 s), so a waiting poll never times out.
pub const POLL_WAIT: Duration = Duration::from_secs(10);

/// The most messages a session keeps; a push past it drops the oldest.
pub const SESSION_QUEUE: usize = 256;

/// How long after its last poll a session still takes pushes.
pub const SESSION_EXPIRY: Duration = Duration::from_secs(30);

/// The reply of a poll: the waiting messages, oldest first.
#[derive(Debug, Default, PartialEq, Eq, raftor::Message)]
pub struct Batch {
    /// The sequence number of the first message; the next poll passes the last one's.
    #[id(1)]
    pub first: u64,
    /// The messages.
    #[id(2)]
    pub messages: Vec<Bytes>,
    /// How many messages were dropped unread since the last batch that reported any.
    #[id(3)]
    pub dropped: u64,
}

impl Batch {
    /// The sequence number of the last message, to pass to the next poll; `after` when
    /// the batch is empty.
    #[must_use]
    pub fn last(&self, after: u64) -> u64 {
        let count = u64::try_from(self.messages.len()).unwrap_or(u64::MAX);
        self.first
            .saturating_add(count)
            .saturating_sub(1)
            .max(after)
    }
}

/// A client's mailbox, kept in memory by the node it lives on.
#[derive(Default)]
pub struct Session {
    /// The waiting messages.
    queue: Mutex<Queue>,
    /// Wakes the polls that wait for a message.
    arrived: Notify,
}

/// The messages of a session, and when it was last polled.
#[derive(Default)]
struct Queue {
    /// The messages, oldest first.
    messages: VecDeque<Bytes>,
    /// The sequence number of the oldest message, or of the next one when empty; from 1.
    first: u64,
    /// Messages dropped unread since the last batch that reported them.
    dropped: u64,
    /// When the client last polled; `None` before its first poll.
    polled: Option<Instant>,
}

impl Queue {
    /// Drop the messages up to sequence number `after`, which the client received.
    fn acknowledge(&mut self, after: u64) {
        self.first = self.first.max(1);
        while self.first <= after && self.messages.pop_front().is_some() {
            self.first = self.first.saturating_add(1);
        }
    }

    /// The waiting messages, as a batch; reports the dropped count once.
    fn batch(&mut self) -> Batch {
        Batch {
            first: self.first,
            messages: self.messages.iter().cloned().collect(),
            dropped: std::mem::take(&mut self.dropped),
        }
    }
}

#[raftor::grain(
    type_id = 0xFFFF_FF00,
    interface = 0xFFFF_FF00,
    version = 1,
    prefer_local
)]
impl Session {
    /// Queue `message` for the client. Refused when the client has not polled within
    /// [`SESSION_EXPIRY`], or never has; the queue is emptied then.
    #[method(id = 1)]
    fn push(&self, ctx: &SharedContext<'_, Self>, message: Bytes) -> Result<(), String> {
        let now = ctx.runtime().read();
        {
            let mut queue = self.lock();
            let live = queue
                .polled
                .is_some_and(|polled| now.saturating_duration_since(polled) < SESSION_EXPIRY);
            if !live {
                queue.messages.clear();
                return Err("the session expired".to_owned());
            }

            queue.first = queue.first.max(1);
            queue.messages.push_back(message);
            if queue.messages.len() > SESSION_QUEUE {
                queue.messages.pop_front();
                queue.first = queue.first.saturating_add(1);
                queue.dropped = queue.dropped.saturating_add(1);
            }
        }
        self.arrived.notify_waiters();

        Ok(())
    }

    /// The messages after sequence number `after`, the last one the client received
    /// (0 at first); waits up to [`POLL_WAIT`] for one when none is waiting.
    #[method(id = 2)]
    async fn poll(&self, ctx: &SharedContext<'_, Self>, after: u64) -> Batch {
        let runtime = ctx.runtime();
        let mut arrived = pin!(self.arrived.notified());
        {
            let mut queue = self.lock();
            let opening = queue.polled.is_none();
            queue.polled = Some(runtime.read());
            queue.acknowledge(after);
            // The first poll opens the session and returns at once, so a client can hand
            // out the session's key without waiting.
            if opening || !queue.messages.is_empty() {
                return queue.batch();
            }
            // Registered before the lock is released, so a push in between still wakes it.
            arrived.as_mut().enable();
        }

        tokio::select! {
            () = arrived => {}
            () = runtime.sleep(POLL_WAIT) => {}
        }
        let mut queue = self.lock();
        queue.polled = Some(runtime.read());
        queue.batch()
    }
}

impl Session {
    /// The queue; a poisoned lock still holds a consistent queue, since no update panics
    /// half-way.
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
