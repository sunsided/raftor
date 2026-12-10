//! The activations of one grain type, and the protocol between callers and activation tasks.
//!
//! Every field of every activation sits behind one lock. Callers enqueue under it and spawn
//! the activation's task if none runs; the task admits turns, and parks (returning the
//! grain's body to the arena) under it. Because both sides decide under the same lock, a
//! message can never arrive just as the task exits and be left without a task.
//!
//! ```mermaid
//! stateDiagram-v2
//!     [*] --> Scheduled: first call (task spawned)
//!     Scheduled --> Parked: queue empty, no turn running
//!     Parked --> Scheduled: call (task spawned)
//!     Parked --> [*]: idle past timeout (deactivated)
//!     Scheduled --> [*]: activation failed
//! ```

use std::collections::HashMap;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use raftor_domain::BoxFuture;
use raftor_domain::CallChain;
use raftor_domain::CallError;
use raftor_domain::GrainId;
use raftor_domain::GrainStorage;
use raftor_domain::TurnKind;
use raftor_domain::quarantine::Failures;
use raftor_domain::turn::TurnGate;
use raftor_domain::turn::reentry_deadlocks;
use raftor_rt::Instant;
use raftor_rt::RuntimeRef;
use tokio::sync::Notify;
use tokio::sync::oneshot;

use crate::Config;
use crate::Grain;
use crate::GrainKind;
use crate::Host;
use crate::Reference as _;
use crate::activation;
use crate::context::Staged;
use crate::host::CallControl;
use crate::metrics::Metrics;
use crate::sync::Mutex;
use crate::sync::lock;

/// An activation's in-memory instance: the grain value and its staged state.
pub(crate) struct Body<G: Grain> {
    /// The grain value its methods run on.
    pub(crate) grain: G,
    /// The grain's state.
    pub(crate) state: Staged<G::State>,
}

/// A turn waiting in an activation's queue.
pub(crate) enum Envelope<G: Grain> {
    /// A method call and the chain of grains waiting on it.
    Call {
        /// The method and its arguments, with the caller's reply channel.
        request: G::Request,
        /// The grains waiting on this call.
        chain: CallChain,
        /// The call's deadline and cancellation.
        control: CallControl,
        /// The span the call was made in, the parent of its turn's span, so the turn joins
        /// the caller's trace; [`tracing::Span::none`] when the caller was in no span, and
        /// for a one-way message, whose sender does not wait: holding its span would keep
        /// the sender's span open until this turn ends (issue #200).
        caller: tracing::Span,
        /// For a one-way message, the exported span it was sent in, which its turn links
        /// to instead of joining that trace.
        cause: Option<raftor_telemetry::W3cContext>,
        /// When the call was queued, to tell its wait in the mailbox from its run. A cold
        /// start moves it on by the time loading took, so the load shows in the `activate`
        /// span and not as mailbox wait.
        queued: Instant,
    },
    /// A timer firing; always an exclusive turn.
    Timer(&'static str),
    /// A reminder firing; always an exclusive turn.
    Reminder {
        /// The reminder's name.
        name: String,
        /// How many earlier ticks did not fire (see [`raftor_domain::reminder::fire`]).
        missed: u64,
        /// The firing's deadline, the host's call timeout: a turn that runs past it is
        /// cancelled, and poisoned after the grace period, as a call's would be.
        control: CallControl,
        /// Told whether the turn committed. Dropped unsent when the turn does not run, which
        /// the firing sees as a failure and retries.
        done: oneshot::Sender<bool>,
    },
}

impl<G: Grain> Envelope<G> {
    /// Whether this is a call that was cancelled or passed its deadline at `now`, so that
    /// nobody waits for its turn.
    fn has_ended(&self, now: Instant) -> bool {
        match self {
            Self::Call { control, .. } | Self::Reminder { control, .. } => control.is_over(now),
            Self::Timer(_) => false,
        }
    }

    /// The kind of turn this envelope runs as.
    fn kind(&self) -> TurnKind {
        match self {
            Self::Call { request, .. } => G::kind(request),
            Self::Timer(_) | Self::Reminder { .. } => TurnKind::Exclusive,
        }
    }
}

/// What the activation task does next, decided under the lock.
pub(crate) enum Next<G: Grain> {
    /// Run this exclusive turn.
    Exclusive(Envelope<G>),
    /// Start these shared turns.
    Shared(Vec<Envelope<G>>),
    /// Nothing to do: the body went back to the arena and the task must exit.
    Parked,
}

/// One activation's bookkeeping.
struct Entry<G: Grain> {
    /// Pending turns, oldest first.
    queue: VecDeque<Envelope<G>>,
    /// Which turns are running.
    gate: TurnGate,
    /// Whether a task is running for this activation.
    scheduled: bool,
    /// The body while parked; `None` while a task holds it, or before the first load.
    body: Option<Arc<Body<G>>>,
    /// When the last call arrived; timers do not count.
    last_call: Instant,
    /// Calls queued since [`Arena::take_calls`] last read them; the grain's load.
    calls: u64,
    /// Wakes a task in a shared phase when a new turn arrives.
    wake: Arc<Notify>,
    /// The registered timers by name, each with the serial of its registration: a timer's
    /// loop runs only while its own registration stands, so one unregistered and
    /// registered again before its old loop woke does not fire twice.
    timers: HashMap<&'static str, u64>,
    /// Whether this node no longer serves the grain ([`Arena::retire`]): the activation
    /// runs what is queued and then goes, and its timers stop.
    retiring: bool,
    /// Who waits for the migration context once the activation goes, and the generation
    /// of the placement released ([`Arena::release`]).
    released: Option<(oneshot::Sender<Vec<u8>>, u64)>,
}

impl<G: Grain> Entry<G> {
    /// Whether nothing runs or waits, so the activation may be deactivated.
    fn is_quiet(&self) -> bool {
        !self.scheduled && self.queue.is_empty()
    }

    /// Whether an exclusive turn is waiting in the queue.
    fn exclusive_queued(&self) -> bool {
        self.queue
            .iter()
            .any(|envelope| envelope.kind() == TurnKind::Exclusive)
    }
}

/// Everything behind the arena's lock.
struct Inner<G: Grain> {
    /// Activations by grain.
    entries: HashMap<GrainId, Entry<G>>,
    /// Activation failures by grain, with the time of the latest; outlives the entries,
    /// until the idle sweep forgets those neither quarantined nor recent.
    failures: HashMap<GrainId, (Failures<Instant>, Instant)>,
    /// The serial the next timer registration gets ([`Entry::timers`]).
    next_timer: u64,
    /// Whether the node lost its Lease: no call is admitted, and every activation goes as
    /// soon as it is idle.
    fenced: bool,
    /// The migration contexts of grains that moved here ([`Arena::adopt`]), until their
    /// activation takes them.
    contexts: HashMap<GrainId, Vec<u8>>,
}

/// The activations of grain type `G` on one host.
pub(crate) struct Arena<G: Grain> {
    /// The host, for references to grains of other types.
    host: Weak<Host>,
    /// Time and spawning.
    runtime: RuntimeRef,
    /// Where Grain State is read and committed.
    storage: Arc<dyn GrainStorage>,
    /// Idle timeout and quarantine policy.
    config: Config,
    /// Every activation's bookkeeping.
    inner: Mutex<Inner<G>>,
    /// The metrics of grain type `G`.
    metrics: Metrics,
    /// The grain type's identity and constructor.
    kind: GrainKind<G>,
}

impl<G: Grain> Arena<G> {
    /// An empty arena belonging to `host`.
    pub(crate) fn new(
        host: Weak<Host>,
        runtime: RuntimeRef,
        storage: Arc<dyn GrainStorage>,
        config: Config,
        kind: GrainKind<G>,
    ) -> Self {
        Self {
            host,
            runtime,
            storage,
            config,
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                failures: HashMap::new(),
                next_timer: 0,
                fenced: false,
                contexts: HashMap::new(),
            }),
            metrics: Metrics::new(kind.type_id()),
            kind,
        }
    }

    /// The grain type's identity and constructor.
    pub(crate) fn kind(&self) -> &GrainKind<G> {
        &self.kind
    }

    /// The host this arena belongs to.
    ///
    /// # Panics
    ///
    /// Panics if the host was dropped while one of its grains still runs.
    pub(crate) fn host(&self) -> Arc<Host> {
        self.host
            .upgrade()
            .expect("host dropped while its grains run")
    }

    /// Where Grain State is read and committed.
    pub(crate) fn storage(&self) -> &dyn GrainStorage {
        &*self.storage
    }

    /// Time and spawning.
    pub(crate) fn runtime(&self) -> &RuntimeRef {
        &self.runtime
    }

    /// The metrics of grain type `G`.
    pub(crate) fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// The host's settings.
    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    /// Queue a call to `id`, activating the grain if needed.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] while the arena is fenced or the activation's queue is full
    /// ([`Config::mailbox_capacity`]); [`CallError::Quarantined`] while the grain is
    /// quarantined; [`CallError::Deadlock`] when `chain` re-enters the grain in a way that
    /// would wait on itself.
    ///
    /// A call that is already cancelled or past its deadline is dropped here, so that it
    /// neither activates the grain nor keeps it alive.
    pub(crate) fn send(
        self: &Arc<Self>,
        id: GrainId,
        request: G::Request,
        chain: CallChain,
        control: CallControl,
    ) -> Result<(), CallError> {
        let now = self.runtime.read();
        if control.is_over(now) {
            return Ok(());
        }

        let mut inner = lock(&self.inner);
        if let Some(refusal) = self.refusal(&inner, &id, G::kind(&request), &chain, now) {
            let method = G::Ref::method_id(&request);
            self.metrics.served(method, Some(refusal.name()));
            return Err(refusal);
        }

        let entry = Self::entry(&mut inner, &id, now);
        entry.last_call = now;
        entry.calls = entry.calls.saturating_add(1);
        // A call without a deadline is a one-way message: nobody waits for its turn.
        let (caller, cause) = if control.deadline.is_some() {
            (tracing::Span::current(), None)
        } else {
            (tracing::Span::none(), raftor_telemetry::current_context())
        };
        self.enqueue(
            entry,
            id,
            Envelope::Call {
                request,
                chain,
                caller,
                cause,
                control,
                queued: now,
            },
        );

        Ok(())
    }

    /// Why a turn of `kind` for `id`, made by `chain`, is refused at `now`; `None` when it
    /// is admitted. Checked before the entry exists, so a refused call leaves no empty
    /// activation behind.
    fn refusal(
        &self,
        inner: &Inner<G>,
        id: &GrainId,
        kind: TurnKind,
        chain: &CallChain,
        now: Instant,
    ) -> Option<CallError> {
        if inner.fenced {
            return Some(CallError::Unavailable);
        }

        if inner
            .failures
            .get(id)
            .is_some_and(|(failures, _)| failures.is_quarantined(now))
        {
            return Some(CallError::Quarantined);
        }

        let entry = inner.entries.get(id);
        let gate = entry.map_or_default(|entry| entry.gate);
        let exclusive_queued = entry.is_some_and(Entry::exclusive_queued);
        if chain.contains(id) && reentry_deadlocks(kind, gate, exclusive_queued) {
            self.metrics.deadlocked();
            return Some(CallError::Deadlock);
        }

        // One-way messages never expire, so a faster sender would grow the queue without
        // bound.
        if entry.is_some_and(|entry| entry.queue.len() >= self.config.mailbox_capacity) {
            self.metrics.mailbox_rejected();
            return Some(CallError::Unavailable);
        }

        None
    }

    /// The entry of `id`, created if the grain has no activation.
    fn entry<'a>(inner: &'a mut Inner<G>, id: &GrainId, now: Instant) -> &'a mut Entry<G> {
        inner.entries.entry(id.clone()).or_insert_with(|| Entry {
            queue: VecDeque::new(),
            gate: TurnGate::default(),
            scheduled: false,
            body: None,
            last_call: now,
            calls: 0,
            wake: Arc::new(Notify::new()),
            timers: HashMap::new(),
            retiring: false,
            released: None,
        })
    }

    /// Append `envelope` to the queue of `entry` and make sure a task will see it.
    fn enqueue(self: &Arc<Self>, entry: &mut Entry<G>, id: GrainId, envelope: Envelope<G>) {
        entry.queue.push_back(envelope);
        if entry.scheduled {
            entry.wake.notify_one();
        } else {
            entry.scheduled = true;
            self.runtime
                .spawn(Box::pin(activation::run(Arc::clone(self), id)));
        }
    }

    /// Queue a turn for the reminder `name` of `id` with `missed` earlier ticks, activating
    /// the grain if needed. Resolves to `Ok` once the turn committed.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] while the arena is fenced or the activation's queue is
    /// full; [`CallError::Quarantined`]
    /// while the grain is; [`CallError::Poisoned`] when the turn did not commit.
    pub(crate) fn fire_reminder(
        self: &Arc<Self>,
        id: GrainId,
        name: String,
        missed: u64,
    ) -> BoxFuture<'static, Result<(), CallError>> {
        let (done, committed) = oneshot::channel();
        let admitted = {
            let now = self.runtime.read();
            let mut inner = lock(&self.inner);
            let chain = CallChain::root();
            if let Some(refusal) = self.refusal(&inner, &id, TurnKind::Exclusive, &chain, now) {
                Err(refusal)
            } else {
                self.metrics.reminder_fired(missed > 0);
                let entry = Self::entry(&mut inner, &id, now);
                entry.last_call = now;
                let deadline = now.checked_add(self.config.call_timeout);
                let control = CallControl::new(deadline);
                let envelope = Envelope::Reminder {
                    name,
                    missed,
                    control,
                    done,
                };
                self.enqueue(entry, id, envelope);
                Ok(())
            }
        };

        Box::pin(async move {
            admitted?;
            match committed.await {
                Ok(true) => Ok(()),
                Ok(false) | Err(_) => Err(CallError::Poisoned),
            }
        })
    }

    /// Register the timer `name` of the current activation of `id`.
    pub(crate) fn register_timer(
        self: &Arc<Self>,
        id: &GrainId,
        name: &'static str,
        period: Duration,
    ) {
        let serial = {
            let mut guard = lock(&self.inner);
            let inner = &mut *guard;
            let Some(entry) = inner.entries.get_mut(id) else {
                return;
            };
            if entry.timers.contains_key(name) {
                return;
            }

            let serial = inner.next_timer;
            inner.next_timer = serial.wrapping_add(1);
            entry.timers.insert(name, serial);
            serial
        };

        let (arena, id, runtime) = (Arc::downgrade(self), id.clone(), self.runtime.clone());
        self.runtime.spawn(Box::pin(async move {
            loop {
                runtime.sleep(period).await;
                let Some(arena) = arena.upgrade() else { break };
                if !arena.fire_timer(&id, serial, name) {
                    break;
                }
            }
        }));
    }

    /// Stop the timer `name` of the current activation of `id`.
    pub(crate) fn unregister_timer(&self, id: &GrainId, name: &'static str) {
        if let Some(entry) = lock(&self.inner).entries.get_mut(id) {
            entry.timers.remove(name);
        }
    }

    /// Queue a timer turn if `id` still has registration `serial` of the timer `name`.
    /// Serials are unique across the arena's activations, so a later activation's timers
    /// never match an earlier one's loop.
    ///
    /// Returns `false` when the registration is gone and its loop should end.
    fn fire_timer(self: &Arc<Self>, id: &GrainId, serial: u64, name: &'static str) -> bool {
        let mut inner = lock(&self.inner);
        let fenced = inner.fenced;
        let Some(entry) = inner.entries.get_mut(id) else {
            return false;
        };
        if entry.timers.get(name) != Some(&serial) {
            return false;
        }

        // While fenced or retiring the tick is skipped but the timer lives on: an activation
        // still running when the lease comes back, or whose release is called off
        // ([`Arena::keep`]), keeps its timers. A tick still queued stands for this one too,
        // so a busy grain does not pile up ticks (issue #189).
        let queued = entry
            .queue
            .iter()
            .any(|turn| matches!(turn, Envelope::Timer(queued) if *queued == name));
        if !fenced && !entry.retiring && !queued {
            self.enqueue(entry, id.clone(), Envelope::Timer(name));
        }

        true
    }

    /// Deactivate every parked activation whose last call is at least the idle timeout
    /// before `now`, and forget the activation failures of grains neither quarantined nor
    /// failed within it. Returns how many were deactivated.
    pub(crate) fn deactivate_idle(&self, now: Instant) -> usize {
        let timeout = self.config.idle_timeout;
        let mut inner = lock(&self.inner);
        inner.failures.retain(|_, (failures, last)| {
            failures.is_quarantined(now) || now.saturating_duration_since(*last) < timeout
        });
        let mut gone = Vec::new();
        inner.entries.retain(|id, entry| {
            let idle =
                entry.is_quiet() && now.saturating_duration_since(entry.last_call) >= timeout;
            if idle {
                gone.push(id.clone());
            }
            !idle
        });
        drop(inner);

        self.metrics.deactivated(gone.len());
        if let Some(host) = self.host.upgrade() {
            host.report_idle(&gone, &self.runtime);
        }
        gone.len()
    }

    /// Stop serving: refuse new calls and timers with [`CallError::Unavailable`], answer
    /// every queued call with it, and deactivate every idle activation. Running turns
    /// finish; their activations go once they are idle. Returns how many were deactivated
    /// at once.
    pub(crate) fn fence(&self) -> usize {
        let mut inner = lock(&self.inner);
        inner.fenced = true;
        inner.contexts.clear();
        for entry in inner.entries.values_mut() {
            for envelope in entry.queue.drain(..) {
                if let Envelope::Call { request, .. } = envelope {
                    G::Ref::fail(request, CallError::Unavailable);
                }
            }
        }

        let before = inner.entries.len();
        inner.entries.retain(|_, entry| !entry.is_quiet());

        before.saturating_sub(inner.entries.len())
    }

    /// Deactivate the activations of every grain `moved` names, which this node no longer
    /// serves: idle ones at once, the others once their queued turns have run, so a Handoff
    /// drains them. Returns how many were deactivated at once.
    pub(crate) fn retire(&self, moved: &dyn Fn(&GrainId) -> bool) -> usize {
        let mut inner = lock(&self.inner);
        inner.contexts.retain(|id, _| !moved(id));
        let before = inner.entries.len();
        inner
            .entries
            .retain(|id, entry| !(entry.is_quiet() && moved(id)));
        for (id, entry) in &mut inner.entries {
            if !entry.retiring && moved(id) {
                entry.retiring = true;
            }
        }

        before.saturating_sub(inner.entries.len())
    }

    /// Stop the activation of `id`, placed under `generation`, for a migration (issue #128):
    /// it runs what is queued and goes. Resolves to its migration context ([`Grain::dehydrate`]); without an
    /// activation, the context it moved here with and has not activated with yet, if any.
    /// Empty when the activation went another way, such as a fence.
    pub(crate) fn release(&self, id: &GrainId, generation: u64) -> BoxFuture<'static, Vec<u8>> {
        let mut inner = lock(&self.inner);
        let quiet = inner.entries.get(id).is_none_or(Entry::is_quiet);
        if quiet {
            let body = inner.entries.remove(id).and_then(|entry| entry.body);
            let kept = inner.contexts.remove(id);
            drop(inner);
            let context = if body.is_some() {
                dehydrate(body)
            } else {
                kept.unwrap_or_default()
            };
            return Box::pin(std::future::ready(context));
        }

        // The activation, loaded or about to be, takes any context it moved here with.
        let entry = inner.entries.get_mut(id).expect("not quiet, so it exists");
        let (waiter, context) = oneshot::channel();
        entry.retiring = true;
        entry.released = Some((waiter, generation));
        Box::pin(async move { context.await.unwrap_or_default() })
    }

    /// Call off a release of `id` ([`Arena::release`]) older than `generation`, the
    /// placement of a call this node admitted: its owner kept the grain here after the
    /// release ran out of time, so the activation stays. A call of the released placement
    /// or an older one, admitted before the release, does not.
    pub(crate) fn keep(&self, id: &GrainId, generation: u64) {
        let mut inner = lock(&self.inner);
        let Some(entry) = inner.entries.get_mut(id) else {
            return;
        };

        if entry
            .released
            .as_ref()
            .is_some_and(|(_, released)| generation > *released)
        {
            entry.released = None;
            entry.retiring = false;
        }
    }

    /// Keep the migration `context` of `id`, which moved here, for its next activation, or
    /// drop the one kept for `None`. A context stays until the grain activates here, moves
    /// on, or its shard leaves this node, so there are at most as many as grains that moved
    /// here and have not run yet.
    pub(crate) fn adopt(&self, id: &GrainId, context: Option<Vec<u8>>) {
        let mut inner = lock(&self.inner);
        match context {
            Some(context) => {
                self.metrics.migrated();
                inner.contexts.insert(id.clone(), context)
            }
            None => inner.contexts.remove(id),
        };
    }

    /// The migration context kept for `id`, taken.
    pub(crate) fn take_context(&self, id: &GrainId) -> Option<Vec<u8>> {
        lock(&self.inner).contexts.remove(id)
    }

    /// Serve again after [`Arena::fence`].
    pub(crate) fn unfence(&self) {
        lock(&self.inner).fenced = false;
    }

    /// How many activations exist, parked or running.
    pub(crate) fn activation_count(&self) -> usize {
        lock(&self.inner).entries.len()
    }

    /// The most turns queued at one activation; 0 without activations.
    pub(crate) fn deepest_mailbox(&self) -> usize {
        let inner = lock(&self.inner);

        inner
            .entries
            .values()
            .map(|entry| entry.queue.len())
            .max()
            .unwrap_or_default()
    }

    /// Whether `id` has an activation, parked or running, or a migration context waiting
    /// for its next one.
    pub(crate) fn is_active(&self, id: &GrainId) -> bool {
        let inner = lock(&self.inner);
        inner.entries.contains_key(id) || inner.contexts.contains_key(id)
    }

    /// The calls queued for each activation since the last time this ran, by the grain's
    /// shard hash, and reset them; activations without calls are left out. Calls to an
    /// activation that has gone since are not counted.
    pub(crate) fn take_calls(&self) -> Vec<(u64, u64)> {
        lock(&self.inner)
            .entries
            .iter_mut()
            .filter(|(_, entry)| entry.calls > 0)
            .map(|(id, entry)| (id.shard_hash(), std::mem::take(&mut entry.calls)))
            .collect()
    }

    /// Deactivate idle activations every quarter of the idle timeout, for as long as the
    /// arena exists.
    pub(crate) fn start_sweeper(self: &Arc<Self>) {
        let (arena, runtime) = (Arc::downgrade(self), self.runtime.clone());
        let grain_type = self.kind.type_id().0;
        let period = self.config.idle_timeout.checked_div(4).unwrap_or_default();
        self.runtime.spawn(Box::pin(async move {
            loop {
                runtime.sleep(period).await;
                let Some(arena) = arena.upgrade() else { break };
                let deactivated = arena.deactivate_idle(runtime.read());
                if deactivated > 0 {
                    tracing::debug!(grain_type, deactivated, "idle sweep");
                }
            }
        }));
    }

    /// Take the parked body of `id` and the activation's wake signal, as its task starts.
    pub(crate) fn claim(&self, id: &GrainId) -> (Option<Arc<Body<G>>>, Arc<Notify>) {
        let mut inner = lock(&self.inner);
        let entry = inner
            .entries
            .get_mut(id)
            .expect("a task runs only for an entry");

        (entry.body.take(), Arc::clone(&entry.wake))
    }

    /// Admit the next turns of `id`, or park: return `body` to the arena and unschedule.
    pub(crate) fn next(&self, id: &GrainId, body: &mut Option<Arc<Body<G>>>) -> Next<G> {
        let now = self.runtime.read();
        let mut inner = lock(&self.inner);
        let fenced = inner.fenced;
        let entry = inner
            .entries
            .get_mut(id)
            .expect("a task runs only for an entry");
        drop_ended_calls(entry, now);
        let Some(head) = entry.queue.front() else {
            if fenced || entry.retiring {
                let gone = inner.entries.remove(id);
                drop(inner);
                if let Some((waiter, _)) = gone.and_then(|entry| entry.released) {
                    // The owner may have stopped waiting; then nobody needs the context.
                    waiter.send(dehydrate(body.take())).ok();
                }
                return Next::Parked;
            }

            entry.body = body.take();
            entry.scheduled = false;
            return Next::Parked;
        };

        let started = entry.gate.try_start(head.kind());
        assert!(started, "the task asks for turns only when none runs");
        let first = entry.queue.pop_front().expect("head exists");
        if first.kind() == TurnKind::Exclusive {
            return Next::Exclusive(first);
        }

        let mut shared = vec![first];
        shared.extend(admit_shared(entry, now));

        Next::Shared(shared)
    }

    /// Record that `finished` shared turns of `id` ended, and admit the shared turns now at
    /// the head of its queue.
    pub(crate) fn finish_shared(&self, id: &GrainId, finished: usize) -> Vec<Envelope<G>> {
        let now = self.runtime.read();
        let mut inner = lock(&self.inner);
        let entry = inner
            .entries
            .get_mut(id)
            .expect("a task runs only for an entry");
        for _ in 0..finished {
            entry.gate.finish(TurnKind::Shared);
        }

        admit_shared(entry, now)
    }

    /// Record that the exclusive turn of `id` ended.
    pub(crate) fn finish_exclusive(&self, id: &GrainId) {
        let mut inner = lock(&self.inner);
        let entry = inner
            .entries
            .get_mut(id)
            .expect("a task runs only for an entry");
        entry.gate.finish(TurnKind::Exclusive);
    }

    /// Clear the failure record of `id` after it activated.
    pub(crate) fn activation_succeeded(&self, id: &GrainId) {
        lock(&self.inner).failures.remove(id);
    }

    /// Drop the activation of `id`, whose shard this node no longer owns, before it loaded,
    /// and answer its queued calls and the `held` ones its task took with
    /// [`CallError::Unavailable`]. Not a failure of the grain: it gets no quarantine strike.
    pub(crate) fn refuse_moved(&self, id: &GrainId, held: Vec<Envelope<G>>) {
        let entry = lock(&self.inner).entries.remove(id);
        let queued = entry.into_iter().flat_map(|entry| entry.queue);
        for envelope in held.into_iter().chain(queued) {
            if let Envelope::Call { request, .. } = envelope {
                let refusal = CallError::Unavailable;
                self.metrics
                    .served(G::Ref::method_id(&request), Some(refusal.name()));
                G::Ref::fail(request, refusal);
            }
        }
    }

    /// Remove the activation of `id` after it failed to activate, and count the failure
    /// towards quarantine. Its queued calls are dropped, which their callers see as
    /// [`CallError::Poisoned`].
    pub(crate) fn fail_activation(&self, id: &GrainId) {
        let now = self.runtime.read();
        let mut inner = lock(&self.inner);
        let entry = inner.entries.remove(id);
        let (failures, last) = inner
            .failures
            .entry(id.clone())
            .or_insert((Failures::default(), now));
        failures.record_failure(now, &self.config.quarantine);
        *last = now;
        self.metrics.activation_failed(failures.is_quarantined(now));
        tracing::warn!(grain = %id, failures = failures.consecutive(), "activation failed");
        drop(inner);

        // The callers see their reply channels close as Poisoned; count it as served so.
        let poisoned: CallError = CallError::Poisoned;
        let queued = entry.into_iter().flat_map(|entry| entry.queue);
        for envelope in queued {
            if let Envelope::Call { request, .. } = &envelope {
                self.metrics
                    .served(G::Ref::method_id(request), Some(poisoned.name()));
            }
        }
    }
}

/// Drop the calls at the head of `entry`'s queue that ended by `now`, so that they neither
/// load the grain nor hold up the turns behind them. Dropping a call drops its reply channel;
/// its caller has already given up.
fn drop_ended_calls<G: Grain>(entry: &mut Entry<G>, now: Instant) {
    while entry.queue.front().is_some_and(|head| head.has_ended(now)) {
        entry.queue.pop_front();
    }
}

/// Start the shared turns at the head of `entry`'s queue, up to the first exclusive one,
/// dropping calls that ended by `now`.
fn admit_shared<G: Grain>(entry: &mut Entry<G>, now: Instant) -> Vec<Envelope<G>> {
    let mut admitted = Vec::new();
    drop_ended_calls(entry, now);
    while entry
        .queue
        .front()
        .is_some_and(|head| head.kind() == TurnKind::Shared)
        && entry.gate.try_start(TurnKind::Shared)
    {
        admitted.push(entry.queue.pop_front().expect("head exists"));
        drop_ended_calls(entry, now);
    }

    admitted
}

/// The migration context of the grain in `body`, if the body is loaded and no shared turn
/// holds it; empty otherwise, and when the hook panics. Call it without the arena's lock:
/// it runs the grain's code.
fn dehydrate<G: Grain>(body: Option<Arc<Body<G>>>) -> Vec<u8> {
    let Some(mut body) = body.and_then(|body| Arc::try_unwrap(body).ok()) else {
        return Vec::new();
    };

    std::panic::catch_unwind(AssertUnwindSafe(|| body.grain.dehydrate())).unwrap_or_else(|_| {
        tracing::warn!("dehydrate hook panicked, context lost");
        Vec::new()
    })
}
