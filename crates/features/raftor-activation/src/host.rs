//! The [`Host`]: every registered grain type's arena on one node, and references into them.

use std::any::Any;
use std::any::TypeId;
use std::collections::HashMap;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use opentelemetry::metrics::Counter;
use raftor_domain::BoxFuture;
use raftor_domain::CallChain;
use raftor_domain::CallError;
use raftor_domain::Epoch;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainStorage;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::Versions;
use raftor_domain::lease::Lease;
use raftor_domain::quarantine;
use raftor_domain::reminder::ReminderStorage;
use raftor_domain::remote::Remote;
use raftor_domain::remote::RemoteCall;
use raftor_rt::Instant;
use raftor_rt::RuntimeRef;
use tokio_util::sync::CancellationToken;

use tracing::Instrument as _;

use crate::Grain;
use crate::GrainKind;
use crate::Replier;
use crate::arena::Arena;
use crate::outbox::Outbox;

/// Settings shared by every grain type on a host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// How long an activation may go without calls before it is deactivated. Timers do not
    /// count as calls; reminder firings do. Checked every quarter of this period.
    pub idle_timeout: Duration,
    /// When grains that keep failing to activate are refused.
    pub quarantine: quarantine::Policy,
    /// How long a caller waits for a reply before the call fails with
    /// [`CallError::Timeout`]. The turn is cancelled at the
    /// same moment (ADR 0006).
    pub call_timeout: Duration,
    /// How long a cancelled exclusive turn may keep running before it is dropped and its
    /// activation poisoned.
    pub cancel_grace: Duration,
    /// How often the node looks for due reminders: a reminder fires up to this late, and a
    /// failed firing is retried after it.
    pub reminder_poll: Duration,
    /// How many turns may wait in one activation's queue. A call or reminder firing that
    /// finds it full fails at once with [`CallError::Unavailable`], so a sender faster than
    /// the grain cannot grow it without bound. Timer ticks are exempt: at most one of each
    /// timer waits.
    pub mailbox_capacity: usize,
}

impl Default for Config {
    /// A 15-minute idle timeout and a 30-second call timeout (both as in Orleans), a 5-second
    /// cancellation grace period (ADR 0006), the default quarantine policy, a one-second
    /// reminder poll, and room for 10 000 waiting turns per activation.
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_mins(15),
            quarantine: quarantine::Policy::default(),
            call_timeout: Duration::from_secs(30),
            cancel_grace: Duration::from_secs(5),
            reminder_poll: Duration::from_secs(1),
            mailbox_capacity: 10_000,
        }
    }
}

/// An arena with its grain type erased, as the host stores it.
trait ErasedArena: Send + Sync {
    /// The arena as the [`Inbox`] of its grain type's requests, boxed as `Any` so that
    /// [`Host::get`] can take it back out as `Arc<dyn Inbox<R::Request>>`.
    fn inbox(self: Arc<Self>) -> Box<dyn Any + Send + Sync>;

    /// Start deactivating idle activations.
    fn start_sweeper(self: Arc<Self>);

    /// How many activations exist.
    fn activation_count(&self) -> usize;

    /// The most turns queued at one activation; see [`Arena::deepest_mailbox`].
    fn deepest_mailbox(&self) -> usize;

    /// Whether `id` has an activation here, or a migration context waiting for one.
    fn is_active(&self, id: &GrainId) -> bool;

    /// The calls per grain since the last read; see [`Arena::take_calls`].
    fn take_calls(&self) -> Vec<(u64, u64)>;

    /// The grain type the arena hosts.
    fn grain_type(&self) -> GrainTypeId;

    /// The interface the grain type implements, and the versions it accepts.
    fn interface(&self) -> (InterfaceId, Versions);

    /// The digest of the code behind the grain type; `None` for a compiled-in one.
    fn code(&self) -> Option<CodeDigest>;

    /// Stop serving (`true`) or serve again (`false`); see [`Arena::fence`].
    fn fence(&self, fenced: bool);

    /// Run `call`, which another node sent, and encode its reply.
    fn call_encoded(self: Arc<Self>, call: RemoteCall) -> BoxFuture<'static, Vec<u8>>;

    /// Deactivate the grains `moved` names; see [`Arena::retire`].
    fn retire(&self, moved: &dyn Fn(&GrainId) -> bool) -> usize;

    /// Fire the reminder `name` of `id`; see [`Arena::fire_reminder`].
    fn fire_reminder(
        self: Arc<Self>,
        id: GrainId,
        name: String,
        missed: u64,
    ) -> BoxFuture<'static, Result<(), CallError>>;

    /// Whether a grain of this type may move to another node (`#[grain(immovable)]`).
    fn movable(&self) -> bool;

    /// Stop `id` for a migration and take its context; see [`Arena::release`].
    fn release(&self, id: &GrainId, generation: u64) -> BoxFuture<'static, Vec<u8>>;

    /// Keep the migration `context` of `id`, or drop it for `None`; see [`Arena::adopt`].
    fn adopt(&self, id: &GrainId, context: Option<Vec<u8>>);

    /// Call off a release of `id`; see [`Arena::keep`].
    fn keep(&self, id: &GrainId, generation: u64);
}

impl<G: Grain> ErasedArena for Arena<G> {
    fn inbox(self: Arc<Self>) -> Box<dyn Any + Send + Sync> {
        let inbox: Arc<dyn Inbox<G::Request>> = self;
        Box::new(inbox)
    }

    fn start_sweeper(self: Arc<Self>) {
        Arena::start_sweeper(&self);
    }

    fn activation_count(&self) -> usize {
        Arena::activation_count(self)
    }

    fn deepest_mailbox(&self) -> usize {
        Arena::deepest_mailbox(self)
    }

    fn take_calls(&self) -> Vec<(u64, u64)> {
        Arena::take_calls(self)
    }

    fn grain_type(&self) -> GrainTypeId {
        self.kind().type_id()
    }

    fn interface(&self) -> (InterfaceId, Versions) {
        (self.kind().interface(), self.kind().versions())
    }

    fn code(&self) -> Option<CodeDigest> {
        self.kind().code_digest()
    }

    fn fence(&self, fenced: bool) {
        if fenced {
            let deactivated = Arena::fence(self);
            let grain_type = self.kind().type_id().0;
            tracing::info!(grain_type, deactivated, "lease lost, fenced");
        } else {
            Arena::unfence(self);
        }
    }

    fn fire_reminder(
        self: Arc<Self>,
        id: GrainId,
        name: String,
        missed: u64,
    ) -> BoxFuture<'static, Result<(), CallError>> {
        Arena::fire_reminder(&self, id, name, missed)
    }

    fn retire(&self, moved: &dyn Fn(&GrainId) -> bool) -> usize {
        Arena::retire(self, moved)
    }

    fn movable(&self) -> bool {
        !G::IMMOVABLE
    }

    fn is_active(&self, id: &GrainId) -> bool {
        Arena::is_active(self, id)
    }

    fn release(&self, id: &GrainId, generation: u64) -> BoxFuture<'static, Vec<u8>> {
        Arena::release(self, id, generation)
    }

    fn adopt(&self, id: &GrainId, context: Option<Vec<u8>>) {
        Arena::adopt(self, id, context);
    }

    fn keep(&self, id: &GrainId, generation: u64) {
        Arena::keep(self, id, generation);
    }

    /// The call runs under the shorter of the caller's remaining time and this host's call
    /// timeout. Its reference has no [`Remote`], so the call is never sent on to a third
    /// node. A call for another interface or version than this type serves answers
    /// [`CallError::VersionMismatch`] without running.
    fn call_encoded(self: Arc<Self>, call: RemoteCall) -> BoxFuture<'static, Vec<u8>> {
        let kind = self.kind();
        if !kind.serves(call.interface, call.version) {
            tracing::debug!(
                grain_type = kind.type_id().0,
                served_interface = kind.interface().0,
                served_version = kind.versions().max,
                called_interface = call.interface.0,
                called_version = call.version,
                "grain type serves another interface version"
            );
            return Box::pin(std::future::ready(crate::wire::encode_failure(
                CallError::VersionMismatch,
            )));
        }

        let own = self.config().call_timeout;
        let target = GrainRef {
            runtime: self.runtime().clone(),
            interface: kind.interface(),
            version: kind.versions().max,
            id: call.grain,
            chain: call.chain,
            outbox: None,
            remote: None,
            timeout: call.timeout.map_or(own, |timeout| timeout.min(own)),
            inbox: Some(self),
            reference: PhantomData,
            // The caller's node counts the call; here the turn does.
            client_calls: None,
        };

        G::Ref::call_encoded(target, call.method, &call.args)
    }
}

/// Creates the arena of one registered grain type once the host exists.
type ArenaFactory =
    Box<dyn FnOnce(Weak<Host>, RuntimeRef, Arc<dyn GrainStorage>, Config) -> Arc<dyn ErasedArena>>;

/// Registers grain types and builds a [`Host`].
///
/// # Examples
///
/// See `raftor::Node::builder`, which wraps this builder.
pub struct HostBuilder {
    /// Time and spawning for every activation.
    runtime: RuntimeRef,
    /// Where Grain State lives.
    storage: Arc<dyn GrainStorage>,
    /// Shared settings.
    config: Config,
    /// One factory per registered grain type, with the Rust type of its references when
    /// typed references reach it ([`HostBuilder::grain`]).
    arenas: Vec<(Option<TypeId>, ArenaFactory)>,
    /// Registered grain type ids, to refuse duplicates.
    type_ids: HashSet<u32>,
    /// Registered interface ids; in v1 each interface has one grain type (ADR 0008).
    interface_ids: HashSet<InterfaceId>,
    /// Where calls to grains owned by other nodes go; `None` on a single node.
    remote: Option<Arc<dyn Remote>>,
    /// The node's Lease; `None` serves always.
    lease: Option<Arc<dyn Lease>>,
    /// Where reminders live; `None` refuses to register one.
    reminders: Option<Arc<dyn ReminderStorage>>,
}

impl HostBuilder {
    /// A builder whose grains run on `runtime` and keep their state in `storage`.
    #[must_use]
    pub fn new(runtime: RuntimeRef, storage: Arc<dyn GrainStorage>) -> Self {
        Self {
            runtime,
            storage,
            config: Config::default(),
            arenas: Vec::new(),
            type_ids: HashSet::new(),
            interface_ids: HashSet::new(),
            remote: None,
            lease: None,
            reminders: None,
        }
    }

    /// Keep reminders in `reminders` (ADR 0007). Without it, registering a reminder fails
    /// with [`CallError::Unavailable`].
    #[must_use]
    pub fn reminders(mut self, reminders: Arc<dyn ReminderStorage>) -> Self {
        self.reminders = Some(reminders);
        self
    }

    /// Replace the default settings.
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// Send calls to grains that [`Remote::is_remote`] names to `remote` instead of
    /// running them here.
    #[must_use]
    pub fn remote(mut self, remote: Arc<dyn Remote>) -> Self {
        self.remote = Some(remote);
        self
    }

    /// Serve only while `lease` is held (ADR 0004). While it is lost, calls fail with
    /// [`CallError::Unavailable`], queued calls are answered with it, and every activation
    /// is deactivated as soon as it is idle; turns already running finish.
    #[must_use]
    pub fn lease(mut self, lease: Arc<dyn Lease>) -> Self {
        self.lease = Some(lease);
        self
    }

    /// Register grain type `G`.
    ///
    /// # Panics
    ///
    /// Panics if `G` or another type with the same `type_id` is already registered, or if
    /// another registered type implements the same interface: in v1 each interface has
    /// exactly one grain type (ADR 0008).
    #[must_use]
    pub fn grain<G: Grain>(self) -> Self {
        self.register(Some(TypeId::of::<G::Ref>()), GrainKind::<G>::of())
    }

    /// Register the grain type `kind` describes, hosted by the Rust type `G`, which may host
    /// other such grain types too. Typed references do not reach it: callers send it
    /// encoded calls ([`Host::call`]).
    ///
    /// # Panics
    ///
    /// As [`HostBuilder::grain`], for the ids `kind` states.
    #[must_use]
    pub fn kind<G: Grain>(self, kind: GrainKind<G>) -> Self {
        self.register(None, kind)
    }

    /// Register `kind`, reached by typed references when `typed` names its Rust type.
    fn register<G: Grain>(mut self, typed: Option<TypeId>, kind: GrainKind<G>) -> Self {
        let (type_id, interface) = (kind.type_id(), kind.interface());
        assert!(
            self.type_ids.insert(type_id.0),
            "grain type id {} registered twice",
            type_id.0
        );
        assert!(
            self.interface_ids.insert(interface),
            "interface id {} is implemented by two grain types",
            interface.0
        );

        let factory: ArenaFactory = Box::new(move |host, runtime, storage, config| {
            Arc::new(Arena::<G>::new(host, runtime, storage, config, kind))
        });
        self.arenas.push((typed, factory));
        self
    }

    /// Build the host and start its idle sweepers. Must run inside the runtime.
    #[must_use]
    pub fn build(self) -> Arc<Host> {
        let Self {
            runtime,
            storage,
            config,
            arenas,
            remote,
            lease,
            reminders,
            ..
        } = self;
        let host = Arc::new_cyclic(|weak: &Weak<Host>| {
            let built: Vec<(Option<TypeId>, Arc<dyn ErasedArena>)> = arenas
                .into_iter()
                .map(|(typed, factory)| {
                    let arena = factory(weak.clone(), runtime.clone(), storage.clone(), config);
                    (typed, arena)
                })
                .collect();
            let by_grain_type = built
                .iter()
                .map(|(_, arena)| (arena.grain_type(), Arc::clone(arena)))
                .collect();
            let arenas = built
                .into_iter()
                .filter_map(|(typed, arena)| Some((typed?, arena)))
                .collect();

            Host {
                runtime: runtime.clone(),
                arenas,
                by_grain_type,
                remote,
                reminders: reminders.clone(),
                config,
                client_calls: crate::metrics::client_calls(),
            }
        });
        crate::metrics::observe(&Arc::downgrade(&host));
        for arena in host.by_grain_type.values() {
            Arc::clone(arena).start_sweeper();
        }

        if let Some(store) = reminders {
            let reminders = crate::reminders::run(Arc::downgrade(&host), store, runtime.clone());
            runtime.spawn(Box::pin(reminders));
        }

        if let Some(lease) = lease {
            if !lease.held() {
                host.fence(true);
            }
            let watchdog = watch_pauses(Arc::downgrade(&host), Arc::clone(&lease), runtime.clone());
            runtime.spawn(Box::pin(watchdog));
            runtime.spawn(Box::pin(follow_lease(Arc::downgrade(&host), lease)));
        }

        host
    }
}

/// Fence `host` whenever `lease` is lost and unfence it when the lease is held again, for
/// as long as the host exists.
async fn follow_lease(host: Weak<Host>, lease: Arc<dyn Lease>) {
    let mut held = lease.held();
    // The lease may have changed since `build` checked it.
    match host.upgrade() {
        Some(host) => host.fence(!held),
        None => return,
    }

    loop {
        lease.until(!held).await;
        held = !held;
        let Some(host) = host.upgrade() else { return };
        host.fence(!held);
    }
}

/// How often the watchdog ticks.
const TICK: Duration = Duration::from_millis(100);

/// How late a tick may run before the node counts as paused: half the Lease's drift bound
/// `D` (ADR 0004), so a pause is caught before it eats the slack, yet a loaded runtime does
/// not flap the Lease.
const PAUSED: Duration = Duration::from_secs(1);

/// Tick every [`TICK`] on `runtime`, for as long as `host` exists, and tell `lease` the node
/// was paused when a tick runs more than [`PAUSED`] late: a frozen VM, a stalled runtime or
/// a clock jump (issue #162).
async fn watch_pauses(host: Weak<Host>, lease: Arc<dyn Lease>, runtime: RuntimeRef) {
    let delays = crate::metrics::tick_delays();
    while host.strong_count() > 0 {
        let before = runtime.read();
        runtime.sleep(TICK).await;
        let late = runtime
            .read()
            .saturating_duration_since(before)
            .saturating_sub(TICK);
        delays.record(late.as_secs_f64(), &[]);
        if late > PAUSED {
            tracing::warn!(
                ?late,
                "the node was paused; its lease is lost until the leader is heard again"
            );
            lease.interrupted();
        }
    }
}

/// The activations of every registered grain type on one node.
pub struct Host {
    /// Time and spawning, for references to grains hosted elsewhere.
    runtime: RuntimeRef,
    /// The arenas typed references reach, by the Rust type of the reference.
    arenas: HashMap<TypeId, Arc<dyn ErasedArena>>,
    /// Every arena by grain type id, for encoded calls and everything else.
    by_grain_type: HashMap<GrainTypeId, Arc<dyn ErasedArena>>,
    /// Where calls to grains owned by other nodes go; `None` on a single node.
    remote: Option<Arc<dyn Remote>>,
    /// Where reminders live; `None` refuses to register one.
    reminders: Option<Arc<dyn ReminderStorage>>,
    /// Shared settings.
    config: Config,
    /// The calls references taken here made, by result (`raftor.calls.client`).
    client_calls: Counter<u64>,
}

impl Host {
    /// Fire the reminder `name` of `grain` as an exclusive turn of the grain's
    /// [`Grain::reminder`], activating it if needed, and resolve once the turn committed.
    /// `missed` counts earlier ticks that did not fire.
    ///
    /// The firing is admitted as a call: it is refused while the node is fenced or the
    /// grain quarantined, and for a grain this node does not serve. Must be called inside
    /// the runtime.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] for a grain served elsewhere, of a type not registered
    /// here, or while fenced; [`CallError::Quarantined`]; [`CallError::Poisoned`] when the
    /// turn did not commit.
    pub(crate) fn fire_reminder(
        &self,
        grain: GrainId,
        name: String,
        missed: u64,
    ) -> BoxFuture<'static, Result<(), CallError>> {
        match self.by_grain_type.get(&grain.type_id) {
            Some(arena) if self.serves(&grain) => {
                Arc::clone(arena).fire_reminder(grain, name, missed)
            }
            _ => Box::pin(std::future::ready(Err(CallError::Unavailable))),
        }
    }

    /// Whether this node serves `grain`: it is of a type registered here and no other
    /// node owns it.
    pub(crate) fn serves(&self, grain: &GrainId) -> bool {
        self.by_grain_type.contains_key(&grain.type_id)
            && !self
                .remote
                .as_ref()
                .is_some_and(|remote| remote.is_remote(grain))
    }

    /// Whether `grain` may move to another node: its type is registered here and not
    /// `#[grain(immovable)]` (issue #128).
    #[must_use]
    pub fn movable(&self, grain: &GrainId) -> bool {
        self.by_grain_type
            .get(&grain.type_id)
            .is_some_and(|arena| arena.movable())
    }

    /// Whether `grain` has an activation here, or a migration context waiting for one;
    /// `false` for a type not registered here.
    #[must_use]
    pub fn is_active(&self, grain: &GrainId) -> bool {
        self.by_grain_type
            .get(&grain.type_id)
            .is_some_and(|arena| arena.is_active(grain))
    }

    /// Tell the [`Remote`], if any, that the activations of `grains` went for being idle
    /// ([`Remote::idle`]), each on a task of its own on `runtime`.
    pub(crate) fn report_idle(&self, grains: &[GrainId], runtime: &RuntimeRef) {
        let Some(remote) = &self.remote else {
            return;
        };
        for grain in grains {
            runtime.spawn(remote.idle(grain));
        }
    }

    /// Stop the activation of `grain`, placed under `generation`, for a migration (issue
    /// #128): it runs what is queued and goes. Resolves to its migration context ([`Grain::dehydrate`]), empty when it
    /// had no activation or its type is not registered here.
    pub fn release(&self, grain: &GrainId, generation: u64) -> BoxFuture<'static, Vec<u8>> {
        match self.by_grain_type.get(&grain.type_id) {
            Some(arena) => arena.release(grain, generation),
            None => Box::pin(std::future::ready(Vec::new())),
        }
    }

    /// Keep the activation of `grain` that a release older than `generation` is stopping
    /// (issue #128): a call placed under `generation` shows that the owner placed the grain
    /// here again after the release ran out of time.
    pub fn keep(&self, grain: &GrainId, generation: u64) {
        if let Some(arena) = self.by_grain_type.get(&grain.type_id) {
            arena.keep(grain, generation);
        }
    }

    /// Keep the migration `context` of `grain`, which moved here, for its next activation
    /// (issue #128), or drop the one kept for `None`; ignored for a type not registered
    /// here.
    pub fn adopt(&self, grain: &GrainId, context: Option<Vec<u8>>) {
        if let Some(arena) = self.by_grain_type.get(&grain.type_id) {
            arena.adopt(grain, context);
        }
    }

    /// Whether this node may run `grain` without a call that names it, as for a due
    /// reminder: it is of a type registered here and the [`Remote`], if any, claims it
    /// ([`Remote::claim`]).
    pub(crate) fn claims(&self, grain: &GrainId) -> bool {
        self.by_grain_type.contains_key(&grain.type_id)
            && self
                .remote
                .as_ref()
                .is_none_or(|remote| remote.claim(grain))
    }

    /// The host's settings.
    pub(crate) fn config(&self) -> Config {
        self.config
    }

    /// Where reminders live, if the host keeps them.
    pub(crate) fn reminder_storage(&self) -> Option<&Arc<dyn ReminderStorage>> {
        self.reminders.as_ref()
    }
    /// The ids of the grain types registered here, which a node states when it connects
    /// to another (ADR 0009).
    #[must_use]
    pub fn grain_types(&self) -> std::collections::BTreeSet<GrainTypeId> {
        self.by_grain_type.keys().copied().collect()
    }

    /// The interfaces of the grain types registered here, with the versions each accepts,
    /// which a node states to the cluster (issue #123).
    #[must_use]
    pub fn interfaces(&self) -> std::collections::BTreeMap<InterfaceId, Versions> {
        self.by_grain_type
            .values()
            .map(|arena| arena.interface())
            .collect()
    }

    /// The grain types registered here, with the digest of the code behind each, which a
    /// node states to the cluster (issue #197); `None` for compiled-in ones.
    #[must_use]
    pub fn codes(&self) -> std::collections::BTreeMap<GrainTypeId, Option<CodeDigest>> {
        self.by_grain_type
            .iter()
            .map(|(&grain_type, arena)| (grain_type, arena.code()))
            .collect()
    }

    /// A reference to grain `key` of the grain type `R` calls, for calls from outside any
    /// grain. On a host with a [`Remote`], the type need not be registered here: calls to a
    /// grain no other node runs then fail with [`CallError::Unavailable`].
    ///
    /// # Panics
    ///
    /// Panics if the grain type is not registered and the host has no [`Remote`].
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        self.get_in_chain(key.into(), CallChain::root(), None)
    }

    /// A reference to grain `key` whose calls carry `chain`, and whose one-way messages wait
    /// in `outbox` if it is given.
    ///
    /// # Panics
    ///
    /// As [`Host::get`]: an unregistered grain type on a host without a [`Remote`] is a
    /// caller bug.
    pub(crate) fn get_in_chain<R: Reference>(
        &self,
        key: GrainKey,
        chain: CallChain,
        outbox: Option<Arc<Outbox>>,
    ) -> R {
        let inbox = self.arenas.get(&TypeId::of::<R>()).map(|arena| {
            *Arc::clone(arena)
                .inbox()
                .downcast::<Arc<dyn Inbox<R::Request>>>()
                .expect("arenas are stored under the TypeId of their grain's reference")
        });
        assert!(
            inbox.is_some() || self.remote.is_some(),
            "grain type {} is not registered",
            R::GRAIN_TYPE.0
        );

        R::from_ref(GrainRef {
            runtime: self.runtime.clone(),
            interface: R::INTERFACE_ID,
            version: R::VERSION,
            timeout: self.config.call_timeout,
            inbox,
            id: GrainId::new(R::GRAIN_TYPE, key),
            chain,
            outbox,
            remote: self.remote.clone(),
            reference: PhantomData,
            client_calls: Some(self.client_calls.clone()),
        })
    }

    /// Run `call`, which another node sent, and encode its reply ([`crate::wire`]). The call
    /// runs as one made here would, under the shorter of the caller's remaining time and
    /// this host's call timeout, and carries the caller's call chain, so a cycle across
    /// nodes fails with [`CallError::Deadlock`]. A grain type not registered here answers
    /// [`CallError::Unavailable`], and a call for another interface or version than the
    /// registered type serves answers [`CallError::VersionMismatch`] without running.
    ///
    /// The call is queued before the returned future is first polled, as with
    /// [`GrainRef::invoke`]: dropping the future unpolled cancels the call, but the turn may
    /// already have started. Must be called inside the runtime.
    pub fn call_encoded(&self, call: RemoteCall) -> BoxFuture<'static, Vec<u8>> {
        match self.by_grain_type.get(&call.grain.type_id) {
            Some(arena) => Arc::clone(arena).call_encoded(call),
            None => Box::pin(std::future::ready(crate::wire::encode_failure(
                CallError::Unavailable,
            ))),
        }
    }

    /// Make `call` from this node, as a typed reference would: send it to the node that
    /// runs the grain if another one does, else run it here. It waits at most the call
    /// timeout ([`Config::call_timeout`]), or less if `call` says so. Resolves to the encoded reply
    /// ([`crate::wire`]), which holds the method's result or its [`CallError`]. This is how
    /// callers reach a grain type registered through [`HostBuilder::kind`], which typed
    /// references do not.
    ///
    /// Must be called inside the runtime.
    ///
    /// # Errors
    ///
    /// The [`CallError`] of a call that could not be delivered to another node, such as
    /// [`CallError::Unavailable`] when it cannot be reached.
    pub fn call(&self, mut call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        call.timeout = Some(call.timeout.map_or(self.config.call_timeout, |timeout| {
            timeout.min(self.config.call_timeout)
        }));
        match &self.remote {
            Some(remote) if remote.is_remote(&call.grain) => remote.call(call),
            _ => {
                let local = self.call_encoded(call);
                Box::pin(async move { Ok(local.await) })
            }
        }
    }

    /// Stop serving (`true`) or serve again (`false`), on every arena.
    fn fence(&self, fenced: bool) {
        for arena in self.by_grain_type.values() {
            arena.fence(fenced);
        }
    }

    /// Deactivate the activations of grains this node no longer serves, as its [`Remote`]
    /// says: idle ones at once, the others once their queued calls have run. Call it
    /// whenever the routes change, such as when a Handoff of a shard begins. Does nothing
    /// on a host without a [`Remote`].
    pub fn retire_moved(&self) {
        let Some(remote) = &self.remote else { return };
        let moved = |grain: &GrainId| remote.is_remote(grain);

        let deactivated: usize = (self.by_grain_type.values())
            .map(|arena| arena.retire(&moved))
            .sum();
        if deactivated > 0 {
            tracing::debug!(deactivated, "retired activations of moved grains");
        }
    }

    /// The Epoch this node writes `grain`'s state under and the placement generation, read at
    /// once ([`Remote::placement`]): the shard's Epoch, as the [`Remote`] sees it when the
    /// grain activates; [`Epoch::ZERO`] and generation 0 on a host without one. `None` when
    /// another node owns the grain by now, which must not be activated here.
    pub(crate) fn placement(&self, grain: &GrainId) -> Option<(Epoch, u64)> {
        self.remote
            .as_ref()
            .map_or(Some((Epoch::ZERO, 0)), |remote| remote.placement(grain))
    }

    /// The calls queued for each activation since the last time this ran, as pairs of the
    /// grain's shard hash and its call count, and reset them; the node's load, which the
    /// leader balances by (issue #122). Grains without calls are left out, and so are
    /// calls to activations that have gone since.
    #[must_use]
    pub fn take_calls(&self) -> Vec<(u64, u64)> {
        self.by_grain_type
            .values()
            .flat_map(|arena| arena.take_calls())
            .collect()
    }

    /// How many activations exist across all grain types.
    #[must_use]
    pub fn activation_count(&self) -> usize {
        self.by_grain_type
            .values()
            .map(|arena| arena.activation_count())
            .sum()
    }

    /// How many activations exist of each registered grain type, none included.
    #[must_use]
    pub fn activations_per_type(&self) -> std::collections::BTreeMap<GrainTypeId, usize> {
        self.by_grain_type
            .iter()
            .map(|(&grain_type, arena)| (grain_type, arena.activation_count()))
            .collect()
    }

    /// The most turns queued at one activation, of each registered grain type.
    pub(crate) fn deepest_mailboxes(&self) -> std::collections::BTreeMap<GrainTypeId, usize> {
        self.by_grain_type
            .iter()
            .map(|(&grain_type, arena)| (grain_type, arena.deepest_mailbox()))
            .collect()
    }
}

/// Where a [`GrainRef`] queues calls to grains hosted here: the arena of the grain type.
pub(crate) trait Inbox<Q>: Send + Sync {
    /// Queue `request` for `id`; see [`Arena::send`].
    fn send(
        self: Arc<Self>,
        id: GrainId,
        request: Q,
        chain: CallChain,
        control: CallControl,
    ) -> Result<(), CallError>;
}

impl<G: Grain> Inbox<G::Request> for Arena<G> {
    fn send(
        self: Arc<Self>,
        id: GrainId,
        request: G::Request,
        chain: CallChain,
        control: CallControl,
    ) -> Result<(), CallError> {
        Arena::send(&self, id, request, chain, control)
    }
}

/// A Grain Reference through the proxy type `R`: the untyped core of every generated proxy.
pub struct GrainRef<R: Reference> {
    /// The arena that hosts the grain type here; `None` where it is not registered, such
    /// as on a client, so that every call goes to the [`Remote`].
    inbox: Option<Arc<dyn Inbox<R::Request>>>,
    /// Time and spawning.
    runtime: RuntimeRef,
    /// The interface calls are made against.
    interface: InterfaceId,
    /// The interface version calls are made at.
    version: u16,
    /// The proxy type, which fixes the requests.
    reference: PhantomData<fn() -> R>,
    /// The grain.
    id: GrainId,
    /// The grains waiting on calls made through this reference.
    chain: CallChain,
    /// Where one-way messages wait for the commit point of the turn that took this
    /// reference; `None` outside exclusive turns of confirmed grains.
    outbox: Option<Arc<Outbox>>,
    /// Where calls go when another node owns the grain; `None` on a single node and for
    /// calls that arrived from another node, which are never sent on.
    remote: Option<Arc<dyn Remote>>,
    /// How long a call waits for its reply: the host's call timeout, or less for a call
    /// that arrived from another node with less time left.
    timeout: Duration,
    /// Where [`GrainRef::invoke`] counts its calls; `None` for a call that arrived from
    /// another node, which the caller's node counts.
    client_calls: Option<Counter<u64>>,
}

impl<R: Reference> Clone for GrainRef<R> {
    fn clone(&self) -> Self {
        Self {
            inbox: self.inbox.clone(),
            runtime: self.runtime.clone(),
            interface: self.interface,
            version: self.version,
            reference: PhantomData,
            id: self.id.clone(),
            chain: self.chain.clone(),
            outbox: self.outbox.clone(),
            remote: self.remote.clone(),
            timeout: self.timeout,
            client_calls: self.client_calls.clone(),
        }
    }
}

impl<R: Reference> GrainRef<R> {
    /// The grain this reference addresses.
    #[must_use]
    pub fn id(&self) -> &GrainId {
        &self.id
    }

    /// Queue `request` for the grain under `control`. The reply arrives on the channel inside
    /// `request`; if that channel is dropped without a reply, the turn panicked, the activation
    /// failed, or the turn was cancelled.
    ///
    /// # Errors
    ///
    /// [`CallError::Quarantined`] and [`CallError::Deadlock`], decided before queueing.
    fn call(&self, request: R::Request, control: CallControl) -> Result<(), CallError> {
        self.dispatch(request, self.chain.clone(), control)
    }

    /// Queue `request` with `chain` here, or send it to the grain's owner if that is another
    /// node.
    ///
    /// # Errors
    ///
    /// As [`GrainRef::call`]; [`CallError::Unavailable`] for a `local` grain owned elsewhere,
    /// or one whose grain type is not registered here and that no other node runs.
    fn dispatch(
        &self,
        request: R::Request,
        chain: CallChain,
        control: CallControl,
    ) -> Result<(), CallError> {
        match &self.remote {
            Some(remote) if remote.is_remote(&self.id) => {
                self.send_remote(remote.as_ref(), request, chain, control)
            }
            _ => match &self.inbox {
                Some(inbox) => Arc::clone(inbox).send(self.id.clone(), request, chain, control),
                None => Err(CallError::Unavailable),
            },
        }
    }

    /// Encode `request` and send it through `remote` on a task of its own, which hands the
    /// reply to the channel inside `request`. The task stops when `control` is cancelled,
    /// dropping the call in flight.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when the grain is `local`, so its calls cannot be encoded,
    /// or the message is one-way and `remote` carries none ([`Remote::carries_one_way`]).
    fn send_remote(
        &self,
        remote: &dyn Remote,
        request: R::Request,
        chain: CallChain,
        control: CallControl,
    ) -> Result<(), CallError> {
        if control.deadline.is_none() && !remote.carries_one_way() {
            return Err(CallError::Unavailable);
        }

        let encoded = R::encode_call(request).ok_or(CallError::Unavailable)?;
        let runtime = &self.runtime;
        let timeout = control
            .deadline
            .map(|deadline| deadline.saturating_duration_since(runtime.read()));
        let reply = remote.call(RemoteCall {
            grain: self.id.clone(),
            interface: self.interface,
            version: self.version,
            method: encoded.method,
            args: encoded.args,
            chain,
            timeout,
        });
        let complete = encoded.complete;
        let token = control.token;
        let sending = async move {
            tokio::select! {
                biased;
                () = token.cancelled() => {}
                reply = reply => {
                    complete(&reply.unwrap_or_else(crate::wire::encode_failure));
                }
            }
        };
        // The task runs in the caller's span, so the call joins the caller's trace.
        runtime.spawn(Box::pin(sending.instrument(tracing::Span::current())));

        Ok(())
    }

    /// Call the method whose request `make` builds around the reply channel, and wait for
    /// its result. Generated proxy methods are this call.
    ///
    /// The request is queued before the returned future is first polled, so calls made one
    /// after another are queued in that order. This must therefore be called inside the
    /// runtime.
    ///
    /// The call has a deadline [`Config::call_timeout`] after it is made. Dropping the
    /// returned future cancels the call: the turn's
    /// [`cancellation`](crate::ExclusiveContext::cancellation) token fires, as it does at the
    /// deadline.
    ///
    /// # Errors
    ///
    /// The future resolves to the method's own error as [`CallError::Application`], to
    /// [`CallError::Timeout`] when the deadline passes first, to [`CallError::Poisoned`] when
    /// the turn panicked, its commit failed or the activation failed, or to
    /// [`CallError::Quarantined`] or [`CallError::Deadlock`], decided before queueing.
    pub fn invoke<T, E>(
        &self,
        make: impl FnOnce(Replier<T, E>) -> R::Request,
    ) -> impl Future<Output = Result<T, CallError<E>>> + Send + 'static
    where
        T: Send + 'static,
        E: Send + 'static,
    {
        let runtime = self.runtime.clone();
        let timeout = self.timeout;
        let control = CallControl::new(runtime.read().checked_add(timeout));
        let (deadline, token) = (control.deadline, control.token.clone());
        let (replier, reply) = tokio::sync::oneshot::channel();
        let request = make(replier);
        let counted = self
            .client_calls
            .clone()
            .map(|calls| (calls, self.id.type_id, R::method_id(&request)));
        let queued = self.call(request, control);
        // Cancels the turn if the caller stops waiting before the reply arrives, including
        // when the future is dropped without ever being polled.
        let cancel_on_drop = token.drop_guard();

        let call = async move {
            queued.map_err(CallError::widen)?;
            let remaining =
                deadline.map(|deadline| deadline.saturating_duration_since(runtime.read()));
            let result = tokio::select! {
                biased;
                result = reply => result,
                () = sleep_or_forever(&runtime, remaining) => return Err(CallError::Timeout),
            };
            cancel_on_drop.disarm();

            // A dropped channel means the turn panicked, the activation failed, or the turn
            // was dropped at its deadline.
            result.unwrap_or_else(|_| {
                let expired = deadline.is_some_and(|deadline| runtime.read() >= deadline);
                Err(if expired {
                    CallError::Timeout
                } else {
                    CallError::Poisoned
                })
            })
        };

        async move {
            let result = call.await;
            if let Some((calls, grain_type, method)) = counted {
                crate::metrics::record_client_call(&calls, grain_type, method, &result);
            }

            result
        }
    }
}

impl<R: Reference> GrainRef<R> {
    /// Send the one-way message whose request `make` builds around a reply channel nobody
    /// reads. Generated proxy methods of `#[method(one_way)]` methods are this call.
    ///
    /// Taken from the context of an exclusive turn of a confirmed grain, the message waits
    /// for that turn's commit point and is discarded if the turn is poisoned. Otherwise it is
    /// queued at once. A one-way message has no deadline and carries no call chain, since
    /// nobody waits for it.
    ///
    /// # Errors
    ///
    /// [`CallError::Quarantined`] when the message is queued at once and the grain is
    /// quarantined. A held message that meets a quarantine when it leaves is dropped and
    /// logged.
    pub fn tell<T, E>(
        &self,
        make: impl FnOnce(Replier<T, E>) -> R::Request,
    ) -> Result<(), CallError>
    where
        T: Send + 'static,
        E: Send + 'static,
    {
        let (replier, _unread) = tokio::sync::oneshot::channel();
        let request = make(replier);
        let Some(outbox) = &self.outbox else {
            return self.send_one_way(request);
        };

        let this = self.clone();
        outbox.hold(Box::new(move || {
            if let Err(error) = this.send_one_way(request) {
                tracing::warn!(grain = %this.id, %error, "held one-way message dropped");
            }
        }));

        Ok(())
    }

    /// Queue a one-way `request`: no deadline, no call chain.
    fn send_one_way(&self, request: R::Request) -> Result<(), CallError> {
        self.dispatch(request, CallChain::root(), CallControl::none())
    }
}

/// The deadline and cancellation of one call, carried with it into the activation.
#[derive(Clone)]
pub(crate) struct CallControl {
    /// When the caller stops waiting; `None` if the timeout reaches past the clock's range.
    pub(crate) deadline: Option<Instant>,
    /// Fires at the deadline or when the caller stops waiting.
    pub(crate) token: CancellationToken,
}

impl CallControl {
    /// A call that ends at `deadline`, not yet cancelled.
    pub(crate) fn new(deadline: Option<Instant>) -> Self {
        Self {
            deadline,
            token: CancellationToken::new(),
        }
    }

    /// No deadline and no caller to cancel: timers and activation hooks.
    pub(crate) fn none() -> Self {
        Self::new(None)
    }

    /// Wait until the call is cancelled or its deadline passes, then cancel its token.
    pub(crate) async fn stopped(&self, runtime: &RuntimeRef) {
        let remaining = self
            .deadline
            .map(|deadline| deadline.saturating_duration_since(runtime.read()));
        tokio::select! {
            biased;
            () = self.token.cancelled() => {}
            () = sleep_or_forever(runtime, remaining) => self.token.cancel(),
        }
    }

    /// What the caller of a call that is over at `now` sees: [`CallError::Timeout`] past
    /// its deadline, [`CallError::Cancelled`] otherwise.
    pub(crate) fn ended_as(&self, now: Instant) -> CallError {
        if self.deadline.is_some_and(|deadline| now >= deadline) {
            CallError::Timeout
        } else {
            CallError::Cancelled
        }
    }

    /// Whether the call is cancelled or past its deadline, judged at `now`.
    pub(crate) fn is_over(&self, now: Instant) -> bool {
        self.token.is_cancelled() || self.deadline.is_some_and(|deadline| now >= deadline)
    }
}

/// Sleep for `duration`, or forever if it is `None`.
async fn sleep_or_forever(runtime: &RuntimeRef, duration: Option<Duration>) {
    match duration {
        Some(duration) => runtime.sleep(duration).await,
        None => std::future::pending().await,
    }
}

/// A generated proxy type such as `AccountRef`, wrapping a [`GrainRef`]: what callers know
/// of a grain type, its ids and how to encode its calls, without its implementation.
pub trait Reference: Sized + Send + Sync + 'static {
    /// The grain type the proxy calls.
    const GRAIN_TYPE: GrainTypeId;
    /// The interface the proxy calls.
    const INTERFACE_ID: InterfaceId;
    /// The interface version the proxy calls at.
    const VERSION: u16;
    /// Whether calls never leave their node (`#[grain(local)]`): they are not encoded, so
    /// no other node and no client can make them.
    const LOCAL: bool = false;

    /// One variant per method: its arguments and the caller's reply channel.
    type Request: Send + 'static;

    /// Wrap the untyped reference.
    fn from_ref(inner: GrainRef<Self>) -> Self;

    /// The stable method id of `request`, for tracing.
    fn method_id(request: &Self::Request) -> MethodId;

    /// Answer `request` with `error` without running it, as when the node stops serving.
    /// By default the request is dropped, so its caller sees [`CallError::Poisoned`]
    /// whatever `error` is; generated references answer with `error` itself.
    fn fail(request: Self::Request, error: CallError) {
        let _ = (request, error);
    }

    /// Run the call of `method` with encoded `args`, sent by another node, on `target`, and
    /// encode its reply. A `local` grain type answers [`CallError::Unavailable`].
    fn call_encoded(
        target: GrainRef<Self>,
        method: MethodId,
        args: &[u8],
    ) -> BoxFuture<'static, Vec<u8>> {
        let _ = (target, method, args);
        Box::pin(std::future::ready(crate::wire::encode_failure(
            CallError::Unavailable,
        )))
    }

    /// Encode `request` for a call on another node; `None` for a `local` grain type, whose
    /// calls never leave the node.
    fn encode_call(request: Self::Request) -> Option<crate::wire::EncodedCall> {
        let _ = request;
        None
    }
}
