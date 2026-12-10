//! The task that runs an activation's turns until its queue is empty.
//!
//! ```mermaid
//! flowchart TD
//!     Next{arena.next} -->|exclusive| Load[load if needed] --> Excl[run with &mut body] --> Commit[commit, then reply] --> Next
//!     Next -->|shared| Load2[load if needed] --> Phase[shared phase: admit more shared turns until none runs] --> Next
//!     Next -->|parked| Exit
//!     Load -->|failed| Fail[drop queue, count failure] --> Exit
//! ```
//!
//! A shared phase runs shared turns as futures on this task, or, for `#[grain(parallel)]`
//! grains, as separate tasks that each hold a clone of the body's `Arc`. Either way, when the
//! phase ends no other reference to the body remains, so the next exclusive turn can take
//! `&mut` through [`Arc::get_mut`].

use std::convert::Infallible;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use raftor_codec::Message;
use raftor_domain::CallChain;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::MethodId;
use raftor_rt::RuntimeRef;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tracing::Instrument;

use crate::ExclusiveContext;
use crate::Grain;
use crate::Reference as _;
use crate::Reply;
use crate::SharedContext;
use crate::arena::Arena;
use crate::arena::Body;
use crate::arena::Envelope;
use crate::arena::Next;
use crate::context::Staged;
use crate::context::TurnEnv;
use crate::context::staged_value;
use crate::host::CallControl;
use crate::metrics::StorageOp;

/// Run the activation of `id` until its queue is empty.
pub(crate) async fn run<G: Grain>(arena: Arc<Arena<G>>, id: GrainId) {
    let (body, wake) = arena.claim(&id);
    let activation = Activation {
        arena,
        id,
        body,
        wake,
    };

    activation.drive().await;
}

/// The state of an activation task.
struct Activation<G: Grain> {
    /// The arena the activation lives in.
    arena: Arc<Arena<G>>,
    /// The grain.
    id: GrainId,
    /// The grain's body; `None` until loaded, and again after poisoning.
    body: Option<Arc<Body<G>>>,
    /// Signalled when a turn is queued while this task runs.
    wake: Arc<Notify>,
}

impl<G: Grain> Activation<G> {
    /// Run turns until the arena parks the activation or loading it fails.
    async fn drive(mut self) {
        loop {
            match self.arena.next(&self.id, &mut self.body) {
                Next::Parked => return,
                Next::Exclusive(envelope) => {
                    let Some(mut held) = self.ensure_loaded(vec![envelope]).await else {
                        return;
                    };

                    let envelope = held.pop().expect("loading returns the turn it held");
                    self.exclusive_turn(envelope).await;
                    self.arena.finish_exclusive(&self.id);
                }
                Next::Shared(envelopes) => {
                    let Some(envelopes) = self.ensure_loaded(envelopes).await else {
                        return;
                    };

                    self.shared_phase(envelopes).await;
                }
            }
        }
    }

    /// Load the body if it is not loaded, before running the turns `held`. Returns them
    /// once the body is loaded; `None` when loading failed and the arena dropped the
    /// activation, its queue and `held`.
    ///
    /// A grain whose shard this node no longer owns, because it moved after the call was
    /// admitted, is not loaded: it would write under the new owner's Epoch. Its calls, `held`
    /// included, fail with [`CallError::Unavailable`], which callers may retry along the new
    /// route, and the grain gets no quarantine strike.
    async fn ensure_loaded(&mut self, mut held: Vec<Envelope<G>>) -> Option<Vec<Envelope<G>>> {
        if self.body.is_some() {
            return Some(held);
        }

        let Some((epoch, generation)) = self.arena.host().placement(&self.id) else {
            tracing::debug!(grain = %self.id, "shard moved away, not activating");
            self.arena.refuse_moved(&self.id, held);
            return None;
        };

        // Under the call that activates the grain, so a cold start's load shows in its trace
        // (issue #199); a root span for a one-way message, a timer or a reminder.
        let caller = held.iter().find_map(|envelope| match envelope {
            Envelope::Call { caller, .. } => Some(caller.clone()),
            _ => None,
        });
        let span = tracing::debug_span!(
            parent: caller.unwrap_or_else(tracing::Span::none),
            "activate",
            grain = %self.id,
            grain_type = self.id.type_id.0,
        );
        let started = self.arena.runtime().read();
        let loaded = load(&self.arena, &self.id, epoch).instrument(span).await;
        let loading = self
            .arena
            .runtime()
            .read()
            .saturating_duration_since(started);
        for envelope in &mut held {
            if let Envelope::Call { queued, .. } = envelope {
                *queued = queued.checked_add(loading).unwrap_or(*queued);
            }
        }
        match loaded {
            Ok(mut body) => {
                body.state.generation = generation;
                self.arena.activation_succeeded(&self.id);
                self.arena.metrics().activated();
                self.body = Some(Arc::new(body));
                Some(held)
            }
            Err(reason) => {
                tracing::warn!(grain = %self.id, %reason, "could not activate");
                self.arena.fail_activation(&self.id);
                None
            }
        }
    }

    /// Run one exclusive turn: the method or timer, then the commit, then the reply.
    async fn exclusive_turn(&mut self, envelope: Envelope<G>) {
        let span = turn_span::<G>(&self.arena, &self.id, &envelope);
        let body = Arc::get_mut(self.body.as_mut().expect("loaded before the turn"))
            .expect("no shared turn holds the body during an exclusive turn");

        let method = method_of::<G>(&envelope);
        let started = self.arena.runtime().read();
        let ended = run_exclusive(&self.arena, &self.id, body, envelope)
            .instrument(span)
            .await;
        let elapsed = self
            .arena
            .runtime()
            .read()
            .saturating_duration_since(started);
        let metrics = self.arena.metrics();
        metrics.turn(elapsed, method);
        if let Some(method) = method {
            metrics.served(method, ended.error);
        }

        if !ended.healthy {
            self.poison();
        }
    }

    /// Run shared turns, admitting more as they arrive, until none runs.
    async fn shared_phase(&mut self, first: Vec<Envelope<G>>) {
        let body = Arc::clone(self.body.as_ref().expect("loaded before the turn"));
        let panicked = if G::PARALLEL {
            self.parallel_phase(body, first).await
        } else {
            self.interleaved_phase(&body, first).await
        };

        if panicked {
            self.poison();
        }
    }

    /// Run shared turns as futures on this task. Returns whether any panicked.
    async fn interleaved_phase(&self, body: &Body<G>, first: Vec<Envelope<G>>) -> bool {
        let mut running: FuturesUnordered<_> = first
            .into_iter()
            .map(|envelope| shared_turn(Arc::clone(&self.arena), self.id.clone(), body, envelope))
            .collect();
        let mut panicked = false;
        while !running.is_empty() {
            let mut finished = 0;
            // Biased: completions first, and no draw from tokio's thread-local RNG, so that
            // seeded simulations and shuttle schedules replay exactly.
            tokio::select! {
                biased;
                Some(turn_panicked) = running.next() => {
                    finished = 1;
                    panicked |= turn_panicked;
                }
                () = self.wake.notified() => {}
            }

            for envelope in self.arena.finish_shared(&self.id, finished) {
                running.push(shared_turn(
                    Arc::clone(&self.arena),
                    self.id.clone(),
                    body,
                    envelope,
                ));
            }
        }

        panicked
    }

    /// Run shared turns as separate tasks. Returns whether any panicked.
    async fn parallel_phase(&self, body: Arc<Body<G>>, first: Vec<Envelope<G>>) -> bool {
        let (done, mut finished_turns) = mpsc::unbounded_channel();
        let spawn = |envelope| {
            let (arena, id, body, done) = (
                Arc::clone(&self.arena),
                self.id.clone(),
                Arc::clone(&body),
                done.clone(),
            );
            self.arena.runtime().spawn(Box::pin(async move {
                let panicked = shared_turn(arena, id, &body, envelope).await;
                // Release the body before reporting, so `Arc::get_mut` succeeds afterwards.
                drop(body);
                // If the drive loop is gone, nobody waits for the outcome.
                done.send(panicked).ok();
            }));
        };

        let mut in_flight = first.len();
        first.into_iter().for_each(spawn);
        let mut panicked = false;
        while in_flight > 0 {
            let mut finished = 0;
            tokio::select! {
                biased;
                Some(turn_panicked) = finished_turns.recv() => {
                    finished = 1;
                    in_flight = in_flight.saturating_sub(1);
                    panicked |= turn_panicked;
                }
                () = self.wake.notified() => {}
            }

            let admitted = self.arena.finish_shared(&self.id, finished);
            in_flight = in_flight.saturating_add(admitted.len());
            admitted.into_iter().for_each(spawn);
        }

        panicked
    }

    /// Discard the body; the next turn loads the grain from storage again.
    fn poison(&mut self) {
        tracing::warn!(grain = %self.id, "activation poisoned");
        self.arena.metrics().poisoned();
        self.body = None;
    }
}

/// The chain, control, request and hook of an exclusive turn's `envelope`. Hooks run on
/// behalf of no caller; only a reminder has a deadline.
fn unpack<G: Grain>(envelope: Envelope<G>) -> (CallChain, CallControl, Option<G::Request>, Hook) {
    let (control, hook) = match envelope {
        Envelope::Call {
            request,
            chain,
            control,
            ..
        } => return (chain, control, Some(request), Hook::None),
        Envelope::Timer(name) => (CallControl::none(), Hook::Timer(name)),
        Envelope::Reminder {
            name,
            missed,
            control,
            done,
        } => (control, Hook::Reminder(name, missed, done)),
    };

    (CallChain::root(), control, None, hook)
}

/// The hook an exclusive turn runs instead of a method.
enum Hook {
    /// None: the turn runs a method.
    None,
    /// The timer of this name.
    Timer(&'static str),
    /// The reminder of this name, with its missed ticks, and where to report the commit.
    Reminder(String, u64, tokio::sync::oneshot::Sender<bool>),
}

/// The method id of a call's `envelope`; `None` for a timer or a reminder.
fn method_of<G: Grain>(envelope: &Envelope<G>) -> Option<MethodId> {
    match envelope {
        Envelope::Call { request, .. } => Some(G::Ref::method_id(request)),
        Envelope::Timer(_) | Envelope::Reminder { .. } => None,
    }
}

/// How an exclusive turn ended.
struct Ended {
    /// Whether the activation stays usable: `false` when the turn panicked, overran its
    /// grace period or its commit failed, so that it must be poisoned.
    healthy: bool,
    /// The [`CallError::name`] of what the caller got; `None` for a success, and for a
    /// timer or a reminder.
    error: Option<&'static str>,
}

impl Ended {
    /// A turn that left the activation usable, with its caller's `error`.
    fn healthy(error: Option<&'static str>) -> Self {
        Self {
            healthy: true,
            error,
        }
    }

    /// A turn after which the activation must be poisoned, with its caller's `error`.
    fn poisoning(error: &CallError) -> Self {
        Self {
            healthy: false,
            error: Some(error.name()),
        }
    }
}

/// Run an exclusive turn on `body`, commit, and release or fail its reply.
async fn run_exclusive<G: Grain>(
    arena: &Arc<Arena<G>>,
    id: &GrainId,
    body: &mut Body<G>,
    envelope: Envelope<G>,
) -> Ended {
    let Body { grain, state } = body;
    let (chain, control, request, hook) = unpack(envelope);
    // Nobody waits for a call that ended while it was queued; skip it.
    let now = arena.runtime().read();
    if control.is_over(now) {
        return Ended::healthy(Some(control.ended_as(now).name()));
    }

    let mut ctx = ExclusiveContext::new(env(arena, id, chain, &control), state);
    let mut done = None;
    let turn = AssertUnwindSafe(async {
        match (request, hook) {
            (Some(request), _) => Some(grain.exclusive(&mut ctx, request).await),
            (None, Hook::Timer(name)) => {
                grain.timer(&mut ctx, name).await;
                None
            }
            (None, Hook::Reminder(name, missed, sender)) => {
                done = Some(sender);
                grain.reminder(&mut ctx, &name, missed).await;
                None
            }
            (None, Hook::None) => unreachable!("an envelope is a call, a timer or a reminder"),
        }
    })
    .catch_unwind();
    let ran = tokio::select! {
        biased;
        ran = turn => ran,
        () = overrun(arena.runtime(), &control, arena.config().cancel_grace) => {
            // Dropping the turn drops its request and reply channel; staged changes are lost
            // with the poisoned body.
            tracing::warn!(grain = %id, "exclusive turn ran past its cancellation grace period");
            return Ended::poisoning(&control.ended_as(arena.runtime().read()));
        }
    };

    // A panic drops the request and its reply channel: the caller sees `Poisoned`.
    let Ok(reply) = ran else {
        return Ended::poisoning(&CallError::Poisoned);
    };
    let (committed, error) = commit(arena, ctx, reply).await;
    if let Some(done) = done {
        // The firing may have stopped waiting; then nobody needs to know.
        done.send(committed).ok();
    }

    Ended {
        healthy: committed,
        error,
    }
}

/// Commit the turn of `ctx`, timed as `raftor.commit.duration`, and release or fail its
/// `reply`. Returns whether it committed, and the [`CallError::name`] of what the caller got.
async fn commit<G: Grain>(
    arena: &Arena<G>,
    mut ctx: ExclusiveContext<'_, G>,
    mut reply: Option<Reply>,
) -> (bool, Option<&'static str>) {
    // No output gate for unconfirmed grains: the reply leaves before the commit.
    let early = if G::UNCONFIRMED {
        reply.take().and_then(Reply::deliver)
    } else {
        None
    };

    let started = arena.runtime().read();
    let committed = ctx.finish().await;
    let elapsed = arena.runtime().read().saturating_duration_since(started);
    arena.metrics().committed(elapsed);
    let error = match reply {
        Some(reply) if committed => reply.deliver(),
        Some(reply) => Some(reply.fail(CallError::Poisoned)),
        None => early,
    };

    (committed, error)
}

/// Run one shared turn and send its reply. Returns whether it panicked.
async fn shared_turn<G: Grain>(
    arena: Arc<Arena<G>>,
    id: GrainId,
    body: &Body<G>,
    envelope: Envelope<G>,
) -> bool {
    let span = turn_span::<G>(&arena, &id, &envelope);
    let Envelope::Call {
        request,
        chain,
        control,
        ..
    } = envelope
    else {
        unreachable!("timers run as exclusive turns");
    };
    let method = G::Ref::method_id(&request);
    let runtime = arena.runtime().clone();
    let now = runtime.read();
    if control.is_over(now) {
        arena
            .metrics()
            .served(method, Some(control.ended_as(now).name()));
        return false;
    }

    let ctx = SharedContext::new(env(&arena, &id, chain, &control), staged_value(&body.state));
    let turn = AssertUnwindSafe(body.grain.shared(ctx, request))
        .catch_unwind()
        .instrument(span);
    let started = runtime.read();
    let (panicked, error) = tokio::select! {
        biased;
        ran = turn => match ran {
            Ok(reply) => (false, reply.deliver()),
            Err(_) => (true, Some(CallError::<Infallible>::Poisoned.name())),
        },
        // Shared turns stage nothing, so dropping one at once is safe (ADR 0006).
        () = control.stopped(&runtime) => (false, Some(control.ended_as(runtime.read()).name())),
    };
    let metrics = arena.metrics();
    metrics.turn(
        runtime.read().saturating_duration_since(started),
        Some(method),
    );
    metrics.served(method, error);

    panicked
}

/// Read the grain's state, build the grain and run its activation hook.
///
/// # Errors
///
/// Returns why activation failed: storage, decoding, the hook, or the hook's commit.
///
/// `epoch` is the shard's Epoch, read before the state, so that a write under it is refused
/// once a newer owner has written.
async fn load<G: Grain>(
    arena: &Arc<Arena<G>>,
    id: &GrainId,
    epoch: Epoch,
) -> Result<Body<G>, String> {
    let started = arena.runtime().read();
    let stored = arena.storage().read(id).await;
    let elapsed = arena.runtime().read().saturating_duration_since(started);
    arena.metrics().storage(StorageOp::Read, elapsed, &stored);
    let stored = stored.map_err(|e| e.to_string())?;
    let state = match stored {
        Some(stored) => {
            let value = G::State::decode(&stored.data).map_err(|e| e.to_string())?;
            Staged::new(value, Some(stored.etag), epoch)
        }
        None => Staged::new(G::State::default(), None, epoch),
    };
    let mut body = Body {
        grain: arena.kind().make(),
        state,
    };
    if let Some(context) = arena.take_context(id) {
        let grain = &mut body.grain;
        if std::panic::catch_unwind(AssertUnwindSafe(|| grain.rehydrate(&context))).is_err() {
            // Like a lost context: the grain starts from `Default` and its state, no strike.
            tracing::warn!(grain = %id, "rehydrate hook panicked, context lost");
            body.grain = arena.kind().make();
        }
    }

    let Body { grain, state } = &mut body;
    let control = CallControl::none();
    let mut ctx = ExclusiveContext::new(env(arena, id, CallChain::root(), &control), state);
    match AssertUnwindSafe(grain.activate(&mut ctx))
        .catch_unwind()
        .await
    {
        Ok(Ok(())) => {}
        Ok(Err(reason)) => return Err(reason),
        Err(_) => return Err("activation hook panicked".into()),
    }
    if !ctx.finish().await {
        return Err("activation commit failed".into());
    }

    drop(ctx);

    Ok(body)
}

/// The surroundings of a turn of `id` on behalf of `chain`, cancelled through `control`.
fn env<G: Grain>(
    arena: &Arc<Arena<G>>,
    id: &GrainId,
    chain: CallChain,
    control: &CallControl,
) -> TurnEnv<G> {
    TurnEnv {
        arena: Arc::clone(arena),
        id: id.clone(),
        chain,
        cancellation: control.token.clone(),
        outbox: None,
    }
}

/// Resolve once the call behind an exclusive turn is over and `grace` has passed since.
///
/// The turn's token fires when the call ends, which gives a cooperative turn the grace period
/// to return (ADR 0006). Never resolves for timers and activation hooks.
async fn overrun(runtime: &RuntimeRef, control: &CallControl, grace: Duration) {
    control.stopped(runtime).await;
    runtime.sleep(grace).await;
}

/// The tracing span of one turn. Grain ids appear in spans, never in metric labels.
/// A call's turn also records how long it waited in the mailbox, as its `queue_ms` field
/// and in the arena's metrics (issue #199).
fn turn_span<G: Grain>(arena: &Arena<G>, id: &GrainId, envelope: &Envelope<G>) -> tracing::Span {
    match envelope {
        Envelope::Call {
            request,
            caller,
            cause,
            queued,
            ..
        } => {
            let wait = arena.runtime().read().saturating_duration_since(*queued);
            let method = G::Ref::method_id(request);
            arena.metrics().queued(wait, method);
            let span = tracing::debug_span!(
                parent: caller,
                "turn",
                grain = %id,
                grain_type = id.type_id.0,
                method = method.0,
                kind = ?G::kind(request),
                queue_ms = wait.as_secs_f64() * 1_000.0,
            );
            if let Some(cause) = *cause {
                raftor_telemetry::link(&span, cause);
            }
            span
        }
        Envelope::Timer(name) => tracing::debug_span!(
            "timer",
            grain = %id,
            grain_type = id.type_id.0,
            timer = name,
        ),
        Envelope::Reminder { name, missed, .. } => tracing::debug_span!(
            "reminder",
            grain = %id,
            grain_type = id.type_id.0,
            reminder = name.as_str(),
            missed,
        ),
    }
}
