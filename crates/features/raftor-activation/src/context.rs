//! What a turn sees: its grain's id, its state, and handles to other grains.
//!
//! The two contexts are distinct types (ADR 0005, amended): only [`ExclusiveContext`] has
//! [`ExclusiveContext::state_mut`], so a shared turn cannot stage a change.

use std::sync::Arc;
use std::time::Duration;

use raftor_codec::Message;
use raftor_domain::CallChain;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::Etag;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::reminder::Reminder;
use raftor_domain::reminder::ReminderStorage;
use raftor_rt::Runtime;
use tokio_util::sync::CancellationToken;

use crate::Grain;
use crate::Reference;
use crate::arena::Arena;
use crate::metrics::StorageOp;
use crate::outbox::Outbox;

/// A grain's state as one turn sees it: the last committed value plus staged changes.
pub(crate) struct Staged<S> {
    /// The current value, including changes not yet committed.
    value: S,
    /// The version `value` was loaded from or last committed as; `None` before the first
    /// write.
    etag: Option<Etag>,
    /// The Epoch writes go under: the shard's when the activation loaded, so a node that
    /// lost the shard since is fenced off by the new owner's writes.
    epoch: Epoch,
    /// Whether `value` changed since the last commit.
    dirty: bool,
    /// The placement generation the activation loaded under, for its [`FencingToken`].
    pub(crate) generation: u64,
}

impl<S: Message> Staged<S> {
    /// State loaded from storage as `value`, stored as version `etag`, written back under
    /// `epoch`.
    pub(crate) fn new(value: S, etag: Option<Etag>, epoch: Epoch) -> Self {
        Self {
            value,
            etag,
            epoch,
            dirty: false,
            generation: 0,
        }
    }

    /// Write `value` if it changed, conditional on the version it was loaded as.
    ///
    /// # Errors
    ///
    /// Returns the storage error; the caller must then poison the activation, since the
    /// staged value no longer matches storage.
    pub(crate) async fn commit<G: Grain<State = S>>(
        &mut self,
        arena: &Arena<G>,
        id: &GrainId,
    ) -> Result<(), raftor_domain::StorageError> {
        if !self.dirty {
            return Ok(());
        }

        let started = arena.runtime().read();
        let written = arena
            .storage()
            .write(id, self.value.encode(), self.etag, self.epoch)
            .await;
        let elapsed = arena.runtime().read().saturating_duration_since(started);
        arena.metrics().storage(StorageOp::Write, elapsed, &written);
        let etag = written?;
        self.etag = Some(etag);
        self.dirty = false;

        Ok(())
    }
}

/// Where a turn runs: its activation's arena, its grain, and the chain of waiting callers.
pub(crate) struct TurnEnv<G: Grain> {
    /// The arena of the grain's type.
    pub(crate) arena: Arc<Arena<G>>,
    /// The grain whose turn this is.
    pub(crate) id: GrainId,
    /// The grains waiting on this turn, not including this one.
    pub(crate) chain: CallChain,
    /// Fires when the turn's call is cancelled or its deadline passes; never for timers and
    /// activation hooks.
    pub(crate) cancellation: CancellationToken,
    /// Where one-way messages wait for the commit point; `None` sends them at once (shared
    /// turns, and `#[grain(unconfirmed)]` grains).
    pub(crate) outbox: Option<Arc<Outbox>>,
}

impl<G: Grain> TurnEnv<G> {
    /// A reference to grain `key` of type `R::Grain`, whose calls carry this turn's chain.
    fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        let chain = self.chain.extended(&self.id);

        self.arena
            .host()
            .get_in_chain(key.into(), chain, self.outbox.clone())
    }
}

/// A number that grows each time another node takes over a grain's shard, or its owner
/// places it anew: the Epoch the activation writes its state under (ADR 0004), then its
/// placement generation. Send it with each write to a system
/// outside the cluster, which keeps the highest token it has seen and refuses lower ones.
/// A deposed owner that still computes then cannot overwrite what the new owner wrote.
///
/// The token is fixed when the activation loads and stays the same for its lifetime:
/// committing or persisting state does not change it, and a stale activation keeps its
/// stale token. It does not reflect the node's current table.
///
/// It is the Epoch followed by the placement generation: a grain of a non-owner placement
/// that its owner places anew within one Epoch gets a higher token too. It fences only
/// targets that check it. On nodes started without an incarnation a restarted owner can
/// reuse a generation, as it can reuse a placement (ADR 0003).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FencingToken {
    /// The Epoch, compared first.
    epoch: u64,
    /// The placement generation, which orders the placements of one Epoch.
    generation: u64,
}

impl FencingToken {
    /// The token as a number, for the target to store and compare: the Epoch in the high
    /// 64 bits and the placement generation in the low ones, so numbers compare as tokens do.
    #[must_use]
    pub fn get(self) -> u128 {
        (u128::from(self.epoch) << 64) | u128::from(self.generation)
    }
}

/// The context of an exclusive turn: read and stage state, persist early, call other grains.
pub struct ExclusiveContext<'a, G: Grain> {
    /// The turn's surroundings.
    env: TurnEnv<G>,
    /// The activation's state; changes stay staged until the commit point.
    staged: &'a mut Staged<G::State>,
    /// Whether a commit inside the turn failed, so that the activation must be poisoned.
    failed_commit: bool,
}

impl<'a, G: Grain> ExclusiveContext<'a, G> {
    /// The context of an exclusive turn in `env` over `staged`. Unless the grain is
    /// `unconfirmed`, one-way messages the turn sends are held until its commit point.
    pub(crate) fn new(mut env: TurnEnv<G>, staged: &'a mut Staged<G::State>) -> Self {
        if !G::UNCONFIRMED {
            env.outbox = Some(Outbox::new());
        }

        Self {
            env,
            staged,
            failed_commit: false,
        }
    }

    /// The token to send with writes to systems outside the cluster ([`FencingToken`]).
    #[must_use]
    pub fn fencing_token(&self) -> FencingToken {
        FencingToken {
            epoch: self.staged.epoch.0,
            generation: self.staged.generation,
        }
    }

    /// The grain this turn runs for.
    #[must_use]
    pub fn id(&self) -> &GrainId {
        &self.env.id
    }

    /// Fires when the caller stops waiting or the call's deadline passes.
    ///
    /// An exclusive turn should then return soon: once [`Config::cancel_grace`] has passed
    /// too, the turn is dropped at its next `.await`, its staged changes are discarded and the
    /// activation is poisoned. Timer turns and the activation hook are never cancelled.
    ///
    /// [`Config::cancel_grace`]: crate::Config::cancel_grace
    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        &self.env.cancellation
    }

    /// The grain's state, with this turn's staged changes.
    #[must_use]
    pub fn state(&self) -> &G::State {
        &self.staged.value
    }

    /// Change the grain's state. The change is committed at the end of the turn, or earlier
    /// by [`ExclusiveContext::persist`].
    pub fn state_mut(&mut self) -> &mut G::State {
        self.staged.dirty = true;

        &mut self.staged.value
    }

    /// Commit the staged state now instead of at the end of the turn, opening the output
    /// gate for what the turn has produced so far: one-way messages sent before this call
    /// leave once the commit succeeds.
    ///
    /// # Errors
    ///
    /// Returns [`CallError::Poisoned`] when the write fails. The activation is then poisoned
    /// once the turn ends, and the turn's reply becomes `Poisoned` too.
    pub async fn persist(&mut self) -> Result<(), CallError> {
        let committed = self.staged.commit(&self.env.arena, &self.env.id).await;
        if let Err(error) = committed {
            tracing::warn!(grain = %self.env.id, %error, "commit failed");
            self.failed_commit = true;
            return Err(CallError::Poisoned);
        }

        if let Some(outbox) = &self.env.outbox {
            outbox.release();
        }

        Ok(())
    }

    /// A reference to grain `key` of type `R::Grain`.
    ///
    /// # Panics
    ///
    /// Panics if that grain type is not registered with the host.
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        self.env.get(key)
    }

    /// Fire [`Grain::timer`] with `name` every `period`, as an exclusive turn, until the
    /// activation is deactivated or the timer is unregistered.
    ///
    /// Timers do not keep the activation alive. Registering a name that is already
    /// registered does nothing. At most one tick of a timer waits at a time: while the
    /// grain is busy for longer than `period`, the ticks it misses are dropped, not run
    /// back to back later.
    pub fn register_timer(&self, name: &'static str, period: Duration) {
        self.env.arena.register_timer(&self.env.id, name, period);
    }

    /// Stop the timer `name`; it fires no more after the current turn.
    pub fn unregister_timer(&self, name: &'static str) {
        self.env.arena.unregister_timer(&self.env.id, name);
    }

    /// Register the durable reminder `name`: fire [`Grain::reminder`] every `period`, first
    /// `period` from now, until it is unregistered (ADR 0007). Unlike a timer, it outlives
    /// the activation, the node and a Handoff of the grain's Shard. Registering a name
    /// again replaces it and restarts its period.
    ///
    /// The reminder is stored at once, not at the end of the turn: it stays registered
    /// even if the turn's commit fails.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the node keeps no reminders, the store fails, or the
    /// stored reminder has a newer Epoch: another node owns the grain now.
    pub async fn register_reminder(&self, name: &str, period: Duration) -> Result<(), CallError> {
        let store = self.reminders()?;
        let now = wall_millis(&**self.env.arena.runtime());
        let reminder = Reminder::new(self.env.id.clone(), name, period, now, self.staged.epoch);

        store.save(reminder).await.map_err(|e| unavailable(&e))
    }

    /// Unregister the reminder `name`; it fires no more once this returns, except for a
    /// firing already queued for this grain, which may still run once. Unregistering a
    /// name that is not registered does nothing. As with registering, the change stands
    /// even if the turn's commit fails.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the node keeps no reminders, the store fails, or the
    /// stored reminder has a newer Epoch: another node owns the grain now.
    pub async fn unregister_reminder(&self, name: &str) -> Result<(), CallError> {
        let store = self.reminders()?;

        store
            .remove(&self.env.id, name, self.staged.epoch)
            .await
            .map_err(|e| unavailable(&e))
    }

    /// Where the node keeps reminders.
    fn reminders(&self) -> Result<Arc<dyn ReminderStorage>, CallError> {
        let host = self.env.arena.host();
        host.reminder_storage()
            .cloned()
            .ok_or(CallError::Unavailable)
    }

    /// Commit at the end of the turn, unless a commit inside the turn already failed.
    ///
    /// Returns whether the turn's effects may be released.
    pub(crate) async fn finish(&mut self) -> bool {
        !self.failed_commit && self.persist().await.is_ok()
    }
}

impl<G: Grain> Drop for ExclusiveContext<'_, G> {
    /// End the turn's hold on one-way messages. Whatever is still held did not reach a
    /// successful commit point (a failed commit, a panic, or a dropped turn) and is discarded.
    fn drop(&mut self) {
        if let Some(outbox) = &self.env.outbox {
            outbox.discard();
            outbox.close();
        }
    }
}

/// The context of a shared turn: read state and call other grains.
pub struct SharedContext<'a, G: Grain> {
    /// The turn's surroundings.
    env: TurnEnv<G>,
    /// The activation's committed state.
    state: &'a G::State,
}

impl<'a, G: Grain> SharedContext<'a, G> {
    /// The context of a shared turn in `env` reading `state`.
    pub(crate) fn new(env: TurnEnv<G>, state: &'a G::State) -> Self {
        Self { env, state }
    }

    /// The grain this turn runs for.
    #[must_use]
    pub fn id(&self) -> &GrainId {
        &self.env.id
    }

    /// The grain's state.
    #[must_use]
    pub fn state(&self) -> &G::State {
        self.state
    }

    /// Fires when the caller stops waiting or the call's deadline passes. The shared turn is
    /// dropped at that moment anyway; the token lets it stop work it started elsewhere.
    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        &self.env.cancellation
    }

    /// A reference to grain `key` of type `R::Grain`.
    ///
    /// # Panics
    ///
    /// Panics if that grain type is not registered with the host.
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        self.env.get(key)
    }

    /// The node's runtime: its clock, and sleeps that follow simulated time in tests. A
    /// shared turn that waits, as a session's poll does, sleeps through it.
    #[must_use]
    pub fn runtime(&self) -> &raftor_rt::RuntimeRef {
        self.env.arena.runtime()
    }
}

/// The value of a [`Staged`] state, for code that reads it outside a turn.
pub(crate) fn staged_value<S>(staged: &Staged<S>) -> &S {
    &staged.value
}

/// The wall time of `runtime` in milliseconds since the Unix epoch, 0 before it.
pub(crate) fn wall_millis(runtime: &dyn Runtime) -> u64 {
    let nanos = runtime.now().as_unix_nanos();
    u64::try_from(nanos.checked_div(1_000_000).unwrap_or(0)).unwrap_or(0)
}

/// A storage failure as [`CallError::Unavailable`], logged.
fn unavailable(error: &raftor_domain::StorageError) -> CallError {
    tracing::warn!(%error, "the reminder store failed");
    CallError::Unavailable
}
