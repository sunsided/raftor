//! Grains compiled to WebAssembly components (issue #132, ADR 0017).
//!
//! A component exports one function, in WIT:
//!
//! ```wit
//! export call: func(state: list<u8>, method: u16, args: list<u8>)
//!     -> result<tuple<list<u8>, list<u8>>, string>;
//! ```
//!
//! Each call is one exclusive turn. The component gets the grain's state and the call's
//! arguments as bytes, in a format of its own choosing. It returns the new state and the
//! reply, or an error message. The node keeps the state through its
//! [`GrainStorage`](raftor_domain::storage::GrainStorage) like any other grain's, and
//! commits it at the end of the turn. An error leaves the state as it was.
//!
//! [`Component::new`] compiles a component once. [`Component::kind`] makes a grain type of
//! it, which [`NodeBuilder::kind`](crate::NodeBuilder::kind) registers. One component may
//! back several grain types. Callers reach them with [`Node::call`](crate::Node::call), and
//! decode the reply with [`decode_reply`].
//!
//! Every activation runs in its own instance, which is granted no WASI capabilities: no
//! files, no environment, no sockets. It can read the clocks and random numbers that every
//! WASI context provides. A call may use at most [`FUEL_PER_CALL`] fuel and the instance at
//! most [`MEMORY_LIMIT`] bytes per linear memory, in a few memories, tables and core
//! instances; growing past a limit is refused, which traps a
//! guest that aborts on a failed allocation, as Rust's does. A call that traps or runs out
//! of fuel answers [`CallError::Poisoned`]: the instance is dropped, the state stays as it
//! was, and the next call starts a new instance.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;

use raftor_activation::ExclusiveContext;
use raftor_activation::Grain;
use raftor_activation::GrainKind;
use raftor_activation::GrainRef;
use raftor_activation::Reference;
use raftor_activation::Replier;
use raftor_activation::Reply;
use raftor_activation::SharedContext;
use raftor_activation::reply;
use raftor_activation::wire;
use raftor_codec::Bytes;
use raftor_codec::DecodeError;
use raftor_codec::Field;
use raftor_codec::Message;
use raftor_codec::Wire;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::TurnKind;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::Versions;
use wasmtime::Config;
use wasmtime::Engine;
use wasmtime::Store;
use wasmtime::StoreLimits;
use wasmtime::StoreLimitsBuilder;
use wasmtime::component::InstancePre;
use wasmtime::component::Linker;
use wasmtime::component::ResourceTable;
use wasmtime::component::TypedFunc;
use wasmtime_wasi::WasiCtx;
use wasmtime_wasi::WasiCtxView;
use wasmtime_wasi::WasiView;

/// The fuel one call may use; about one unit per WebAssembly instruction.
///
/// shortcut: one fixed limit for every component; make it part of [`Component::kind`] once
/// a grain type needs another.
pub const FUEL_PER_CALL: u64 = 100_000_000;

/// The most linear memory, in bytes, one instance may grow to.
///
/// shortcut: fixed, like [`FUEL_PER_CALL`].
pub const MEMORY_LIMIT: usize = 64 * 1024 * 1024;

/// The most core instances one component instance may create. A Rust component for
/// `wasm32-wasip2` creates a handful; wasmtime's default is 10,000.
const INSTANCE_LIMIT: usize = 32;

/// The most linear memories one instance may create; wasmtime's default is 10,000.
const MEMORIES_LIMIT: usize = 8;

/// The most tables one instance may create; wasmtime's default is 10,000.
const TABLES_LIMIT: usize = 32;

/// The most elements one table may hold; wasmtime sets no limit.
const TABLE_ELEMENTS_LIMIT: usize = 65_536;

/// How much fuel a call uses before it lets other tasks of the runtime run.
const FUEL_PER_YIELD: u64 = 100_000;

/// The component's export, as the WIT in the module docs declares it.
const EXPORT: &str = "call";

/// The signature of [`EXPORT`]: state, method and arguments, to the new state and the
/// reply, or an error message.
type CallFn = TypedFunc<(Vec<u8>, u16, Vec<u8>), (Result<(Vec<u8>, Vec<u8>), String>,)>;

/// Decode the reply of a call to a WebAssembly grain, encoded as [`crate::Node::call`]
/// returns it, into the component's reply bytes.
///
/// # Errors
///
/// [`CallError::Application`] with the component's error message, or the [`CallError`] of
/// a call that did not complete.
pub fn decode_reply(reply: &[u8]) -> Result<Vec<u8>, CallError<String>> {
    wire::decode_reply::<Bytes, String>(reply).map(|bytes| bytes.0)
}

/// Why a component could not be loaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadError(String);

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cannot load the component: {}", self.0)
    }
}

impl std::error::Error for LoadError {}

impl From<wasmtime::Error> for LoadError {
    fn from(error: wasmtime::Error) -> Self {
        Self(format!("{error:#}"))
    }
}

/// A compiled WebAssembly component, ready to back grain types.
#[derive(Clone)]
pub struct Component {
    /// What every activation of it instantiates.
    loaded: Arc<Loaded>,
    /// The SHA-256 digest of the component's bytes, which the node states to the cluster so
    /// that members running other code for a grain type are noticed (issue #197).
    digest: CodeDigest,
}

impl Component {
    /// Compile the component in `bytes`, the contents of a `.wasm` file.
    ///
    /// # Errors
    ///
    /// A [`LoadError`] when `bytes` is not a valid component, imports more than WASI, or
    /// does not export `call`.
    pub fn new(bytes: &[u8]) -> Result<Self, LoadError> {
        let mut config = Config::new();
        config.consume_fuel(true);
        let engine = Engine::new(&config)?;
        let component = wasmtime::component::Component::new(&engine, bytes)?;
        if component.get_export_index(None, EXPORT).is_none() {
            return Err(LoadError(format!("it exports no `{EXPORT}`")));
        }

        let mut linker = Linker::new(&engine);
        wasmtime_wasi::p2::add_to_linker_async(&mut linker)?;
        let pre = linker.instantiate_pre(&component)?;
        let sha256 = ring::digest::digest(&ring::digest::SHA256, bytes);
        let digest = sha256
            .as_ref()
            .try_into()
            .map(CodeDigest::Sha256)
            .map_err(|_| LoadError("SHA-256 gave no 32 bytes".to_owned()))?;

        Ok(Self {
            loaded: Arc::new(Loaded { engine, pre }),
            digest,
        })
    }

    /// Grain type `type_id`, which implements `interface` at `versions` with this
    /// component's code. Every node of a cluster must register the same component under
    /// the same ids (ADR 0017).
    #[must_use]
    pub fn kind(
        &self,
        type_id: GrainTypeId,
        interface: InterfaceId,
        versions: Versions,
    ) -> GrainKind<WasmGrain> {
        let loaded = Arc::clone(&self.loaded);
        let make = move || WasmGrain {
            loaded: Some(Arc::clone(&loaded)),
            instance: Mutex::default(),
        };

        GrainKind::new(type_id, interface, versions, make).code(self.digest)
    }

    /// The SHA-256 digest of the component's bytes.
    #[must_use]
    pub fn digest(&self) -> CodeDigest {
        self.digest
    }
}

/// A compiled component and what instantiates it.
struct Loaded {
    /// The engine the component was compiled for.
    engine: Engine,
    /// The component, linked against WASI.
    pre: InstancePre<Sandbox>,
}

impl Loaded {
    /// A new instance, with no WASI capabilities, under the [`limits`].
    async fn instantiate(&self) -> wasmtime::Result<Instance> {
        let sandbox = Sandbox {
            wasi: WasiCtx::builder().build(),
            table: ResourceTable::new(),
            limits: limits(),
        };
        let mut store = Store::new(&self.engine, sandbox);
        store.limiter(|sandbox| &mut sandbox.limits);
        store.fuel_async_yield_interval(Some(FUEL_PER_YIELD))?;
        // Instantiating runs the component's start code, which uses fuel too.
        store.set_fuel(FUEL_PER_CALL)?;
        let instance = self.pre.instantiate_async(&mut store).await?;
        let call = instance.get_typed_func(&mut store, EXPORT)?;

        Ok(Instance { store, call })
    }
}

/// The limits of one instance: [`MEMORY_LIMIT`] bytes per memory, and few instances,
/// memories and tables, so a component cannot reserve much before its first call.
fn limits() -> StoreLimits {
    StoreLimitsBuilder::new()
        .memory_size(MEMORY_LIMIT)
        .instances(INSTANCE_LIMIT)
        .memories(MEMORIES_LIMIT)
        .tables(TABLES_LIMIT)
        .table_elements(TABLE_ELEMENTS_LIMIT)
        .build()
}

/// What one instance may reach: an empty WASI context, and its limits.
struct Sandbox {
    /// WASI with no capabilities.
    wasi: WasiCtx,
    /// The instance's WASI resources.
    table: ResourceTable,
    /// The instance's limits; see [`limits`].
    limits: StoreLimits,
}

impl WasiView for Sandbox {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

/// One instance of a component.
struct Instance {
    /// The instance's store.
    store: Store<Sandbox>,
    /// The component's export.
    call: CallFn,
}

/// The state of a WebAssembly grain: the component's bytes, as field 1.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WasmState {
    /// The state as the component encoded it.
    pub bytes: Bytes,
}

impl Message for WasmState {
    fn encode_fields(&self, buf: &mut Vec<u8>) {
        self.bytes.encode_field(1, buf);
    }

    fn merge_field(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<bool, DecodeError> {
        match id {
            1 => self.bytes.merge(id, wire, input).map(|()| true),
            _ => Ok(false),
        }
    }
}

/// A call to a WebAssembly grain.
pub struct WasmCall {
    /// The method called.
    method: MethodId,
    /// Its arguments, as the component decodes them.
    args: Vec<u8>,
    /// Where the component's reply goes.
    replier: Replier<Bytes, String>,
}

/// The grain that runs a WebAssembly component's code. Register it only through
/// [`Component::kind`]: its constants are placeholders, and the [`Default`] grain has no
/// component, so every call to it answers [`CallError::Unavailable`].
#[derive(Default)]
pub struct WasmGrain {
    /// The component; `None` only for the [`Default`] grain.
    loaded: Option<Arc<Loaded>>,
    /// The activation's instance, made by its first call; `None` again after a trap. The
    /// lock is never taken: turns are exclusive and reach it through `&mut self`. It makes
    /// the grain [`Sync`].
    instance: Mutex<Option<Instance>>,
}

impl WasmGrain {
    /// Run the component's `call` on this activation's instance, making the instance first
    /// if needed. An instance that traps, or whose call is dropped, is not kept.
    ///
    /// # Errors
    ///
    /// The trap, or why the instance could not be made.
    async fn run(
        &mut self,
        state: Vec<u8>,
        method: MethodId,
        args: Vec<u8>,
    ) -> wasmtime::Result<Result<(Vec<u8>, Vec<u8>), String>> {
        let loaded = self
            .loaded
            .as_ref()
            .ok_or_else(|| wasmtime::Error::msg("no component"))?;
        let slot = self
            .instance
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let mut instance = match slot.take() {
            Some(instance) => instance,
            None => loaded.instantiate().await?,
        };

        instance.store.set_fuel(FUEL_PER_CALL)?;
        let (result,) = instance
            .call
            .call_async(&mut instance.store, (state, method.0, args))
            .await?;
        *slot = Some(instance);

        Ok(result)
    }
}

/// The reference type of WebAssembly grains. No caller holds one: callers send encoded
/// calls (`Node::call`, `Client::call`), which run on the node they reach, so it never
/// encodes a call; it only decodes the calls that arrive. Its ids are placeholders, as
/// [`WasmGrain`]'s are.
pub struct WasmRef;

impl Reference for WasmRef {
    const GRAIN_TYPE: GrainTypeId = WasmGrain::TYPE_ID;
    const INTERFACE_ID: InterfaceId = WasmGrain::INTERFACE_ID;
    const VERSION: u16 = WasmGrain::VERSION;

    type Request = WasmCall;

    fn from_ref(_inner: GrainRef<WasmRef>) -> Self {
        Self
    }

    fn method_id(request: &WasmCall) -> MethodId {
        request.method
    }

    fn fail(request: WasmCall, error: CallError) {
        // The caller may have stopped waiting.
        request.replier.send(Err(error.widen())).ok();
    }

    fn call_encoded(
        target: GrainRef<WasmRef>,
        method: MethodId,
        args: &[u8],
    ) -> BoxFuture<'static, Vec<u8>> {
        let args = args.to_vec();
        let call = target.invoke(move |replier| WasmCall {
            method,
            args,
            replier,
        });

        Box::pin(async move { wire::encode_reply(&call.await) })
    }
}

impl Grain for WasmGrain {
    const TYPE_ID: GrainTypeId = GrainTypeId(u32::MAX);
    const INTERFACE_ID: InterfaceId = InterfaceId(u32::MAX);
    const VERSION: u16 = 1;
    const PARALLEL: bool = false;

    type State = WasmState;
    type Request = WasmCall;
    type Ref = WasmRef;

    fn kind(_request: &WasmCall) -> TurnKind {
        TurnKind::Exclusive
    }

    fn exclusive<'a, 'b: 'a>(
        &'a mut self,
        ctx: &'a mut ExclusiveContext<'b, Self>,
        request: WasmCall,
    ) -> BoxFuture<'a, Reply> {
        Box::pin(async move {
            let WasmCall {
                method,
                args,
                replier,
            } = request;
            let state = ctx.state().bytes.0.clone();
            let result = match self.run(state, method, args).await {
                Ok(Ok((state, out))) => {
                    ctx.state_mut().bytes = Bytes(state);
                    Ok(Bytes(out))
                }
                Ok(Err(error)) => Err(CallError::Application(error)),
                Err(trap) if self.loaded.is_none() => {
                    tracing::warn!(grain = %ctx.id(), "{trap:#}");
                    Err(CallError::Unavailable)
                }
                Err(trap) => {
                    tracing::warn!(grain = %ctx.id(), "component trapped: {trap:#}");
                    Err(CallError::Poisoned)
                }
            };

            reply(replier, result)
        })
    }

    fn shared<'a>(
        &'a self,
        _ctx: SharedContext<'a, Self>,
        request: WasmCall,
    ) -> BoxFuture<'a, Reply> {
        // Never called: every call is exclusive.
        Box::pin(std::future::ready(reply(
            request.replier,
            Err(CallError::Unavailable),
        )))
    }
}

#[cfg(test)]
mod tests {
    //! The limits of an instance.

    use wasmtime::ResourceLimiter as _;

    use super::*;

    /// Every resource an instance creates is capped, not only memory size.
    #[test]
    fn limits_every_resource() {
        let mut limits = limits();
        assert_eq!(limits.instances(), INSTANCE_LIMIT);
        assert_eq!(limits.memories(), MEMORIES_LIMIT);
        assert_eq!(limits.tables(), TABLES_LIMIT);
        let grows = |result: wasmtime::Result<bool>| result.unwrap();
        assert!(grows(limits.table_growing(0, TABLE_ELEMENTS_LIMIT, None)));
        assert!(!grows(limits.table_growing(
            0,
            TABLE_ELEMENTS_LIMIT + 1,
            None
        )));
        assert!(!grows(limits.memory_growing(0, MEMORY_LIMIT + 1, None)));
    }
}
