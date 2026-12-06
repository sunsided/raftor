//! Turn kinds, admission and the deadlock rule (ADR 0005).
//!
//! An activation keeps its pending turns in one FIFO queue. [`TurnGate`] decides whether the
//! turn at the head may start:
//!
//! ```mermaid
//! stateDiagram-v2
//!     Idle --> Exclusive: head is exclusive
//!     Idle --> Shared: head is shared
//!     Shared --> Shared: head is shared
//!     Shared --> Idle: last shared turn ends
//!     Exclusive --> Idle: exclusive turn ends
//! ```
//!
//! Only the head is considered, so once an exclusive turn is queued, the shared turns behind
//! it wait until it has run: writer preference.
//!
//! [`CallChain`] records which grains a call passed through, so that a cycle back into a busy
//! activation fails at once with `CallError::Deadlock` ([`reentry_deadlocks`]).

use std::sync::Arc;

use crate::GrainId;

/// Whether a turn may change the grain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TurnKind {
    /// `&mut self`: no other turn of the activation runs alongside it.
    Exclusive,
    /// `&self`: may run alongside other shared turns of the activation.
    Shared,
}

/// Which turns of one activation are running.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TurnGate {
    /// Whether an exclusive turn is running.
    exclusive: bool,
    /// How many shared turns are running. Zero whenever `exclusive` is set.
    shared: usize,
}

impl TurnGate {
    /// Start the queue's head turn of kind `head` if the rules allow it now.
    ///
    /// Returns whether it started. A shared turn starts unless an exclusive turn runs; an
    /// exclusive turn starts only when nothing runs.
    ///
    /// # Panics
    ///
    /// Panics if `usize::MAX` shared turns already run, which memory rules out.
    pub fn try_start(&mut self, head: TurnKind) -> bool {
        match head {
            TurnKind::Exclusive if self.is_idle() => self.exclusive = true,
            TurnKind::Shared if !self.exclusive => {
                self.shared = self
                    .shared
                    .checked_add(1)
                    .expect("fewer than usize::MAX shared turns run at once");
            }
            _ => return false,
        }

        true
    }

    /// Record that a running turn of kind `kind` ended.
    ///
    /// # Panics
    ///
    /// Panics if no turn of that kind is running, which means the caller lost track.
    pub fn finish(&mut self, kind: TurnKind) {
        match kind {
            TurnKind::Exclusive => {
                assert!(self.exclusive, "finished an exclusive turn that never ran");
                self.exclusive = false;
            }
            TurnKind::Shared => {
                self.shared = self
                    .shared
                    .checked_sub(1)
                    .expect("finished a shared turn that never ran");
            }
        }
    }

    /// Whether no turn is running.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        !self.exclusive && self.shared == 0
    }

    /// Whether an exclusive turn is running.
    #[must_use]
    pub fn is_exclusive(&self) -> bool {
        self.exclusive
    }
}

/// Whether a call that re-enters an activation already in its call chain would deadlock.
///
/// The activation's earlier turn in the chain is waiting for this call. The call can only
/// run if it is shared, no exclusive turn runs, and no exclusive turn is queued that it
/// would have to wait behind. Anything else waits forever, so it fails at once instead.
#[must_use]
pub fn reentry_deadlocks(call: TurnKind, gate: TurnGate, exclusive_queued: bool) -> bool {
    call == TurnKind::Exclusive || gate.is_exclusive() || exclusive_queued
}

/// The grains whose turns are waiting, directly or indirectly, on a call.
///
/// Carried with every call. A call made from inside a turn carries the caller's chain plus
/// the caller's own Grain Id; a call from outside any grain carries the empty chain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CallChain(Arc<[GrainId]>);

impl FromIterator<GrainId> for CallChain {
    /// The chain of `grains`, the outermost caller first: the inverse of
    /// [`CallChain::grains`], for chains that crossed the wire.
    fn from_iter<I: IntoIterator<Item = GrainId>>(grains: I) -> Self {
        Self(grains.into_iter().collect())
    }
}

impl CallChain {
    /// The chain of a call made from outside any grain.
    #[must_use]
    pub fn root() -> Self {
        Self::default()
    }

    /// The chain of a call made by a turn of `caller` that runs on behalf of `self`.
    #[must_use]
    pub fn extended(&self, caller: &GrainId) -> Self {
        Self(self.0.iter().chain([caller]).cloned().collect())
    }

    /// Whether a turn of `id` is waiting on this call.
    #[must_use]
    pub fn contains(&self, id: &GrainId) -> bool {
        self.0.contains(id)
    }

    /// The grains in the chain, the outermost caller first.
    #[must_use]
    pub fn grains(&self) -> &[GrainId] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    //! Admission and deadlock rules.

    use super::*;

    /// Shared turns overlap each other but never an exclusive turn.
    #[test]
    fn shared_turns_overlap_only_each_other() {
        let mut gate = TurnGate::default();

        assert!(gate.try_start(TurnKind::Shared));
        assert!(gate.try_start(TurnKind::Shared));
        assert!(!gate.try_start(TurnKind::Exclusive));

        gate.finish(TurnKind::Shared);
        gate.finish(TurnKind::Shared);

        assert!(gate.try_start(TurnKind::Exclusive));
        assert!(!gate.try_start(TurnKind::Shared));
        assert!(!gate.try_start(TurnKind::Exclusive));
    }

    /// Re-entry is allowed only for a shared call into shared turns with no writer waiting.
    #[test]
    fn reentry_rule() {
        let mut shared = TurnGate::default();
        shared.try_start(TurnKind::Shared);
        let mut exclusive = TurnGate::default();
        exclusive.try_start(TurnKind::Exclusive);

        assert!(!reentry_deadlocks(TurnKind::Shared, shared, false));
        assert!(reentry_deadlocks(TurnKind::Shared, shared, true));
        assert!(reentry_deadlocks(TurnKind::Exclusive, shared, false));
        assert!(reentry_deadlocks(TurnKind::Shared, exclusive, false));
    }

    /// A chain grows by the caller and remembers every grain on the way.
    #[test]
    fn chain_extends() {
        let (a, b) = (
            GrainId::new(crate::GrainTypeId(1), 1),
            GrainId::new(crate::GrainTypeId(1), 2),
        );
        let chain = CallChain::root().extended(&a).extended(&b);

        assert!(chain.contains(&a) && chain.contains(&b));
        assert_eq!(chain.grains(), [a, b]);
        assert!(!CallChain::root().contains(&chain.grains()[0]));
    }

    /// Finishing a turn that never started is a bug.
    #[test]
    #[should_panic(expected = "never ran")]
    fn finishing_unknown_turn_panics() {
        TurnGate::default().finish(TurnKind::Exclusive);
    }
}
