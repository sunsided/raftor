//! The [`Host`]: every registered grain type's arena on one node, and references into them.

use std::any::Any;
use std::any::TypeId;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use raftor_domain::CallChain;
use raftor_domain::CallError;
use raftor_domain::GrainId;
use raftor_domain::GrainKey;
use raftor_domain::GrainStorage;
use raftor_domain::quarantine;
use raftor_rt::RuntimeRef;

use crate::Grain;
use crate::Replier;
use crate::arena::Arena;

/// Settings shared by every grain type on a host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// How long an activation may go without calls before it is deactivated. Timers do not
    /// count as calls. Checked every quarter of this period.
    pub idle_timeout: Duration,
    /// When grains that keep failing to activate are refused.
    pub quarantine: quarantine::Policy,
}

impl Default for Config {
    /// A 15-minute idle timeout (as in Orleans) and the default quarantine policy.
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_mins(15),
            quarantine: quarantine::Policy::default(),
        }
    }
}

/// An arena with its grain type erased, as the host stores it.
trait ErasedArena: Send + Sync {
    /// The arena as `Any`, to downcast to `Arena<G>`.
    fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;

    /// Start deactivating idle activations.
    fn start_sweeper(self: Arc<Self>);

    /// How many activations exist.
    fn activation_count(&self) -> usize;
}

impl<G: Grain> ErasedArena for Arena<G> {
    fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    fn start_sweeper(self: Arc<Self>) {
        Arena::start_sweeper(&self);
    }

    fn activation_count(&self) -> usize {
        Arena::activation_count(self)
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
    /// One factory per registered grain type, by Rust type.
    arenas: Vec<(TypeId, ArenaFactory)>,
    /// Registered grain type ids, to refuse duplicates.
    type_ids: HashSet<u32>,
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
        }
    }

    /// Replace the default settings.
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// Register grain type `G`.
    ///
    /// # Panics
    ///
    /// Panics if `G` or another type with the same `type_id` is already registered.
    #[must_use]
    pub fn grain<G: Grain>(mut self) -> Self {
        assert!(
            self.type_ids.insert(G::TYPE_ID.0),
            "grain type id {} registered twice",
            G::TYPE_ID.0
        );

        let factory: ArenaFactory = Box::new(|host, runtime, storage, config| {
            Arc::new(Arena::<G>::new(host, runtime, storage, config))
        });
        self.arenas.push((TypeId::of::<G>(), factory));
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
            ..
        } = self;
        let host = Arc::new_cyclic(|weak: &Weak<Host>| Host {
            arenas: arenas
                .into_iter()
                .map(|(type_id, factory)| {
                    let arena = factory(weak.clone(), runtime.clone(), storage.clone(), config);
                    (type_id, arena)
                })
                .collect(),
        });
        for arena in host.arenas.values() {
            Arc::clone(arena).start_sweeper();
        }

        host
    }
}

/// The activations of every registered grain type on one node.
pub struct Host {
    /// One arena per registered grain type, by Rust type.
    arenas: HashMap<TypeId, Arc<dyn ErasedArena>>,
}

impl Host {
    /// A reference to grain `key` of type `R::Grain`, for calls from outside any grain.
    ///
    /// # Panics
    ///
    /// Panics if `R::Grain` is not registered.
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        self.get_in_chain(key.into(), CallChain::root())
    }

    /// A reference to grain `key` whose calls carry `chain`.
    #[expect(
        clippy::panic,
        reason = "an unregistered grain type is a caller bug; `Node::get` documents the panic"
    )]
    pub(crate) fn get_in_chain<R: Reference>(&self, key: GrainKey, chain: CallChain) -> R {
        let arena = self
            .arenas
            .get(&TypeId::of::<R::Grain>())
            .unwrap_or_else(|| panic!("grain type {} is not registered", R::Grain::TYPE_ID.0));
        let arena = Arc::clone(arena)
            .into_any()
            .downcast::<Arena<R::Grain>>()
            .expect("arenas are stored under their grain's TypeId");

        R::from_ref(GrainRef {
            arena,
            id: GrainId::new(R::Grain::TYPE_ID, key),
            chain,
        })
    }

    /// How many activations exist across all grain types.
    #[must_use]
    pub fn activation_count(&self) -> usize {
        self.arenas
            .values()
            .map(|arena| arena.activation_count())
            .sum()
    }
}

/// A Grain Reference to a grain of type `G`: the untyped core of every generated proxy.
pub struct GrainRef<G: Grain> {
    /// The arena that hosts the grain.
    arena: Arc<Arena<G>>,
    /// The grain.
    id: GrainId,
    /// The grains waiting on calls made through this reference.
    chain: CallChain,
}

impl<G: Grain> Clone for GrainRef<G> {
    fn clone(&self) -> Self {
        Self {
            arena: Arc::clone(&self.arena),
            id: self.id.clone(),
            chain: self.chain.clone(),
        }
    }
}

impl<G: Grain> GrainRef<G> {
    /// The grain this reference addresses.
    #[must_use]
    pub fn id(&self) -> &GrainId {
        &self.id
    }

    /// Queue `request` for the grain. The reply arrives on the channel inside `request`; if
    /// that channel is dropped without a reply, the turn panicked or the activation failed.
    ///
    /// # Errors
    ///
    /// [`CallError::Quarantined`] and [`CallError::Deadlock`], decided before queueing.
    pub fn call(&self, request: G::Request) -> Result<(), CallError> {
        self.arena
            .send(self.id.clone(), request, self.chain.clone())
    }

    /// Call the method whose request `make` builds around the reply channel, and wait for
    /// its result. Generated proxy methods are this call.
    ///
    /// The request is queued before the returned future is first polled, so calls made one
    /// after another are queued in that order. This must therefore be called inside the
    /// runtime.
    ///
    /// # Errors
    ///
    /// The future resolves to the method's own error as [`CallError::Application`], to
    /// [`CallError::Poisoned`] when the turn panicked, its commit failed or the activation
    /// failed, or to an error of [`GrainRef::call`].
    pub fn invoke<T, E>(
        &self,
        make: impl FnOnce(Replier<T, E>) -> G::Request,
    ) -> impl Future<Output = Result<T, CallError<E>>> + Send + 'static
    where
        T: Send + 'static,
        E: Send + 'static,
    {
        let (replier, reply) = tokio::sync::oneshot::channel();
        let queued = self.call(make(replier));

        async move {
            queued.map_err(CallError::widen)?;
            // A dropped channel means the turn panicked or the activation failed.
            reply.await.unwrap_or(Err(CallError::Poisoned))
        }
    }
}

/// A generated proxy type such as `AccountRef`, wrapping a [`GrainRef`].
pub trait Reference: Sized {
    /// The grain type the proxy calls.
    type Grain: Grain;

    /// Wrap the untyped reference.
    fn from_ref(inner: GrainRef<Self::Grain>) -> Self;
}
