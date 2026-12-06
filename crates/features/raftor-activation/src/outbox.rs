//! The output gate's hold on one-way messages (ADR 0004, ADR 0006).
//!
//! An exclusive turn of a confirmed grain owns an [`Outbox`]. One-way messages sent through
//! references taken from its context wait there until the turn's next commit point:
//! [`ExclusiveContext::persist`](crate::ExclusiveContext::persist) or the end of the turn.
//! If the turn is poisoned instead, they are discarded with it.

use std::sync::Arc;

use crate::sync::Mutex;
use crate::sync::lock;

/// Sends one held message.
pub(crate) type Send = Box<dyn FnOnce() + std::marker::Send>;

/// One turn's held one-way messages.
#[derive(Default)]
pub(crate) struct Outbox(Mutex<State>);

/// What the outbox holds, behind its lock.
#[derive(Default)]
struct State {
    /// Messages sent since the last commit point, oldest first.
    held: Vec<Send>,
    /// Whether the turn has ended. A reference kept past its turn then sends at once.
    closed: bool,
}

impl Outbox {
    /// A new, open outbox, shared with the references its turn hands out.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Hold `send` until the next commit point, or run it now if the turn has ended.
    pub(crate) fn hold(&self, send: Send) {
        let mut state = lock(&self.0);
        if state.closed {
            drop(state);
            send();
            return;
        }

        state.held.push(send);
    }

    /// The commit point succeeded: send every held message, oldest first.
    pub(crate) fn release(&self) {
        let held = std::mem::take(&mut lock(&self.0).held);
        for send in held {
            send();
        }
    }

    /// The turn ended without a successful commit point: discard every held message.
    pub(crate) fn discard(&self) {
        lock(&self.0).held.clear();
    }

    /// The turn ended; later messages are sent at once.
    pub(crate) fn close(&self) {
        lock(&self.0).closed = true;
    }
}
