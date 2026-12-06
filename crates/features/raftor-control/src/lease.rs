//! [`RaftLease`]: the node Lease, renewed by contact with the Raft leader (ADR 0004).

use std::pin::pin;
use std::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use openraft::AsyncRuntime as _;
use openraft::Instant as _;
use openraft::Raft;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver as _;
use openraft::type_config::alias::AsyncRuntimeOf;
use openraft::type_config::alias::InstantOf;
use raftor_domain::BoxFuture;
use raftor_domain::lease::Lease;

use crate::ControlConfig;
use crate::ControlStateMachine;

/// The Lease of one node: held while less than its period has passed since the node last
/// heard from the leader, or, on the leader, since a quorum last acknowledged it.
///
/// A node that has never heard from a leader does not hold it.
pub struct RaftLease<C: ControlConfig> {
    /// The node's Raft instance, whose metrics report the contact.
    raft: Raft<C, ControlStateMachine<C>>,
    /// The Lease period `L`.
    period: Duration,
}

impl<C: ControlConfig> RaftLease<C> {
    /// The lease of `raft`'s node, with period `period`. `period` must exceed the Raft
    /// election timeout, so that a leader change does not expire leases (ADR 0004).
    #[must_use]
    pub fn new(raft: Raft<C, ControlStateMachine<C>>, period: Duration) -> Self {
        Self { raft, period }
    }

    /// When the lease runs out, from the last contact the metrics report; `None` without
    /// any contact.
    fn expiry(&self) -> Option<InstantOf<C>> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let contact = if metrics.state == ServerState::Leader {
            metrics.last_quorum_acked
        } else {
            metrics.last_leader_contact
        };

        contact.and_then(|at| at.checked_add(self.period))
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
            while self.held() != held {
                let changed = pin!(metrics.changed());
                let closed = match self.expiry().filter(|_| !held) {
                    Some(expiry) => {
                        let expired = pin!(AsyncRuntimeOf::<C>::sleep_until(expiry));
                        match select(changed, expired).await {
                            Either::Left((changed, _)) => changed.is_err(),
                            Either::Right(((), _)) => false,
                        }
                    }
                    None => changed.await.is_err(),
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
}
