//! [`RaftLease`]: the node Lease, renewed by contact with the Raft leader (ADR 0004).

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Mutex;
use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use openraft::AsyncRuntime as _;
use openraft::Instant as _;
use openraft::LogIdOptionExt as _;
use openraft::Raft;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver as _;
use openraft::metrics::SerdeInstant;
use openraft::type_config::alias::AsyncRuntimeOf;
use openraft::type_config::alias::InstantOf;
use raftor_domain::BoxFuture;
use raftor_domain::lease::Lease;
use tokio::sync::watch;

use crate::ControlConfig;
use crate::ControlStateMachine;

/// The Lease of one node: held while less than its period has passed since the last
/// contact with the leader, or on the leader, the last acknowledgement by a quorum, whose
/// commit index the node has applied (issue #158). A node that hears from the leader but
/// does not apply the log loses it, as one cut off does.
///
/// A leader that is the only voter of every configuration of its membership counts as in
/// contact at every check, so it holds the Lease while it applies the log. During a joint
/// change that adds other voters it is not alone, and needs their acknowledgements.
///
/// A node that has never heard from a leader does not hold it.
pub struct RaftLease<C: ControlConfig> {
    /// The node's Raft instance, whose metrics report the contact.
    raft: Raft<C, ControlStateMachine<C>>,
    /// The Lease period `L`.
    period: Duration,
    /// The contacts seen and the commit index at each.
    contacts: Mutex<Contacts<InstantOf<C>>>,
    /// Bumped on every [`Lease::interrupted`], to wake [`Lease::until`].
    interrupts: watch::Sender<u64>,
}

impl<C: ControlConfig> RaftLease<C> {
    /// The lease of `raft`'s node, with period `period`. `period` must exceed the Raft
    /// election timeout, so that a leader change does not expire leases (ADR 0004).
    #[must_use]
    pub fn new(raft: Raft<C, ControlStateMachine<C>>, period: Duration) -> Self {
        Self {
            raft,
            period,
            contacts: Mutex::new(Contacts::default()),
            interrupts: watch::Sender::new(0),
        }
    }

    /// When the lease runs out, from the last contact the metrics report whose commit
    /// index the node has applied; `None` without one.
    fn expiry(&self) -> Option<InstantOf<C>> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let leader = metrics.state == ServerState::Leader;
        let alone = leader
            && metrics
                .membership_config
                .membership()
                .voter_ids()
                .all(|voter| voter == metrics.id);
        // A leader that alone forms a quorum gets no acknowledgements, and needs none: no
        // other node can be elected while it lives, as openraft's own lease rule has it.
        let contact = if alone {
            Some(InstantOf::<C>::now())
        } else if leader {
            metrics.last_quorum_acked.map(SerdeInstant::into_inner)
        } else {
            metrics.last_leader_contact.map(SerdeInstant::into_inner)
        };
        let contact = contact.map(|at| (metrics.cluster_committed.index(), at));
        let applied = metrics.last_applied.index();
        let mut contacts = self.contacts.lock().expect("no code panics holding it");

        contacts
            .applied(contact, applied)
            .and_then(|at| at.checked_add(self.period))
    }
}

/// The contacts a node saw, each with the commit index it learned then, until it applies
/// that index. Every metrics change records one: the Host follows the Lease and so checks
/// it on each.
#[derive(Debug)]
struct Contacts<I> {
    /// The latest contact whose commit index the node has applied.
    applied: Option<I>,
    /// Later contacts, by rising commit index, and each the latest seen with its index.
    pending: VecDeque<(Option<u64>, I)>,
    /// When the node was last found paused; no contact up to then counts.
    floor: Option<I>,
}

impl<I> Default for Contacts<I> {
    fn default() -> Self {
        Self {
            applied: None,
            pending: VecDeque::new(),
            floor: None,
        }
    }
}

/// shortcut: past this many pending contacts the oldest is dropped, which only shortens the
/// Lease; raise it if a node ever lags that many commits behind for less than `L`.
const PENDING: usize = 1_024;

impl<I: Copy + Ord> Contacts<I> {
    /// Record `contact`, a commit index and the time the node learned it, then return the
    /// latest contact whose index is at most `applied`, the index the node has applied.
    fn applied(&mut self, contact: Option<(Option<u64>, I)>, applied: Option<u64>) -> Option<I> {
        if let Some((index, at)) = contact.filter(|&(_, at)| Some(at) > self.floor) {
            match self.pending.back_mut() {
                // A later contact for no newer index only moves that index's time on.
                Some((last, time)) if *last >= index => *time = (*time).max(at),
                _ => self.pending.push_back((index, at)),
            }
            if self.pending.len() > PENDING {
                self.pending.pop_front();
            }
        }

        while let Some(&(index, at)) = self.pending.front()
            && index <= applied
        {
            self.applied = self.applied.max(Some(at));
            self.pending.pop_front();
        }

        self.applied
    }

    /// Forget every contact up to `now`, when the node was found paused.
    fn pause(&mut self, now: I) {
        self.floor = Some(now);
        self.applied = None;
        self.pending.clear();
    }
}

impl<C: ControlConfig> Lease for RaftLease<C> {
    fn held(&self) -> bool {
        self.expiry()
            .is_some_and(|expiry| InstantOf::<C>::now() < expiry)
    }

    /// Re-checks whenever the metrics change, and at the expiry while waiting for the
    /// lease to run out. Once Raft has shut down the lease counts as lost for good.
    fn until(&self, held: bool) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut metrics = self.raft.metrics();
            let mut interrupts = self.interrupts.subscribe();
            while self.held() != held {
                let changed = pin!(metrics.changed());
                let interrupted = pin!(interrupts.changed());
                let event = select(changed, interrupted);
                // `Some(closed)` once the metrics end; an interrupt or an expiry is `None`.
                let closed = match self.expiry().filter(|_| !held) {
                    Some(expiry) => {
                        let expired = pin!(AsyncRuntimeOf::<C>::sleep_until(expiry));
                        match select(event, expired).await {
                            Either::Left((Either::Left((changed, _)), _)) => changed.is_err(),
                            Either::Left((Either::Right(_), _)) | Either::Right(_) => false,
                        }
                    }
                    None => match event.await {
                        Either::Left((changed, _)) => changed.is_err(),
                        Either::Right(_) => false,
                    },
                };
                if closed {
                    if !held {
                        return;
                    }
                    std::future::pending::<()>().await;
                }
            }
        })
    }

    fn interrupted(&self) {
        let now = InstantOf::<C>::now();
        self.contacts
            .lock()
            .expect("no code panics holding it")
            .pause(now);
        self.interrupts
            .send_modify(|count| *count = count.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    //! Which contact renews the Lease.

    use super::Contacts;

    /// A node that applies what it learns at each contact is renewed by every one.
    #[test]
    fn an_applied_contact_renews() {
        let mut contacts = Contacts::default();
        assert_eq!(contacts.applied(Some((Some(5), 10)), Some(5)), Some(10));
        assert_eq!(contacts.applied(Some((Some(5), 20)), Some(5)), Some(20));
    }

    /// A node whose apply is stuck keeps hearing from the leader, but no contact after the
    /// last one it applied renews it.
    #[test]
    fn a_stuck_apply_renews_nothing() {
        let mut contacts = Contacts::default();
        assert_eq!(contacts.applied(Some((Some(5), 10)), Some(5)), Some(10));
        for at in 11..100 {
            assert_eq!(contacts.applied(Some((Some(6), at)), Some(5)), Some(10));
        }
    }

    /// A short lag costs nothing once the node catches up: it is renewed by the latest
    /// contact it has applied, not the first.
    #[test]
    fn a_short_lag_renews_once_applied() {
        let mut contacts = Contacts::default();
        assert_eq!(contacts.applied(Some((Some(5), 10)), Some(4)), None);
        assert_eq!(contacts.applied(Some((Some(7), 12)), Some(5)), Some(10));
        assert_eq!(contacts.applied(Some((Some(7), 14)), Some(7)), Some(14));
        assert_eq!(contacts.applied(None, Some(7)), Some(14));
    }

    /// After a pause no contact up to it counts, even one the metrics still report, and
    /// the first contact after it renews again.
    #[test]
    fn a_pause_forgets_earlier_contacts() {
        let mut contacts = Contacts::default();
        assert_eq!(contacts.applied(Some((Some(5), 10)), Some(5)), Some(10));
        contacts.applied(Some((Some(6), 12)), Some(5));
        contacts.pause(20);
        assert_eq!(contacts.applied(Some((Some(6), 12)), Some(6)), None);
        assert_eq!(contacts.applied(Some((Some(6), 20)), Some(6)), None);
        assert_eq!(contacts.applied(Some((Some(6), 21)), Some(6)), Some(21));
    }

    /// The pending contacts stay bounded, dropping the oldest.
    #[test]
    fn pending_contacts_are_bounded() {
        let mut contacts = Contacts::default();
        for index in 0..2_000_u64 {
            contacts.applied(Some((Some(index + 1), index)), Some(0));
        }
        assert_eq!(contacts.pending.len(), super::PENDING);
    }
}
