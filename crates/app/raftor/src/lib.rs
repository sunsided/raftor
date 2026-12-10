//! Orleans-style virtual actors for Rust.
//!
//! A grain is addressed by its id, activated on its first call and deactivated when idle.
//! Its methods run as turns: `&mut self` methods as exclusive turns, `&self` methods as shared
//! turns that may overlap each other (ADR 0005). State changes are staged and committed at
//! the end of the turn, and the reply is held until that commit succeeds (ADRs 0004, 0006).
//!
//! # Examples
//!
//! ```
//! use raftor::{ExclusiveContext, Node, SharedContext};
//!
//! #[derive(Default, raftor::Message)]
//! pub struct CounterState {
//!     #[id(1)]
//!     count: u64,
//! }
//!
//! #[derive(Default)]
//! pub struct Counter;
//!
//! #[raftor::grain(type_id = 1, state = CounterState)]
//! impl Counter {
//!     #[method(id = 1)]
//!     fn add(&mut self, ctx: &mut ExclusiveContext<'_, Self>, n: u64) -> u64 {
//!         ctx.state_mut().count += n;
//!         ctx.state().count
//!     }
//!
//!     #[method(id = 2)]
//!     fn get(&self, ctx: &SharedContext<'_, Self>) -> u64 {
//!         ctx.state().count
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let node = Node::builder().grain::<Counter>().build();
//! let counter: CounterRef = node.get(7);
//!
//! assert_eq!(counter.add(2).await, Ok(2));
//! assert_eq!(counter.get().await, Ok(2));
//! # }
//! ```
//!
//! # `#[grain]`
//!
//! `#[raftor::grain(type_id = n, interface = n, version = n, min_version = n, state = Type,
//! parallel, unconfirmed, local, prefer_local, immovable)]` goes on the grain type's inherent `impl` block. Only
//! `type_id` is required; `interface` defaults to `type_id`, `version` to 1, `min_version`
//! to `version` and `state` to `()`. The type accepts calls of versions
//! `min_version..=version`, so a new build that keeps an old version's methods serves its
//! callers during a rolling upgrade (ADR 0008). The type id and interface id
//! [`session::SESSION_TYPE_ID`] are reserved for the built-in [`session::Session`].
//!
//! Every function below may be `fn` or `async fn`; a turn that awaits nothing need not be
//! `async`.
//!
//! - `#[method(id = n)] fn name(&mut self | &self, ctx, args…) -> T` is callable
//!   through the generated `<Name>Ref` proxy, which returns `Result<T, CallError>`. A method
//!   returning `Result<T, E>` yields `Result<T, CallError<E>>` with `E` passed through as
//!   [`CallError::Application`]. Exclusive methods take `&mut ExclusiveContext<'_, Self>`,
//!   shared methods `&SharedContext<'_, Self>`. Arguments are owned and moved, never
//!   serialized, on a local call. A call from another node is encoded: every argument,
//!   the result and the error type must be codec values (`#[derive(raftor::Message)]`
//!   structs and enums, integers, `bool`, `String`, `()`), unless the grain is `local`.
//! - `#[method(id = n, one_way)] fn name(&mut self | &self, ctx, args…)` returns nothing.
//!   Its proxy method queues the message and returns `Result<(), CallError>` at once. Sent
//!   through a reference taken from an exclusive turn's context, the message waits for that
//!   turn's commit point (output gate) and is discarded if the turn is poisoned.
//! - `#[timer] fn name(&mut self, ctx, name: &'static str)` runs for every timer the
//!   grain registered with [`ExclusiveContext::register_timer`].
//! - `#[reminder] fn name(&mut self, ctx, name: &str, missed: u64)` runs for every durable
//!   reminder the grain registered with [`ExclusiveContext::register_reminder`]; `missed`
//!   counts the ticks that an outage skipped.
//! - `#[activate] fn name(&mut self, ctx) -> Result<(), String>` runs once the state is
//!   loaded; an error or panic fails the activation.
//! - `#[dehydrate] fn name(&mut self) -> Vec<u8>` runs when the activation moves to another
//!   node ([`Node::migrate`]), after its queued turns; the bytes, its migration context,
//!   carry in-memory data that is not in the state. A panic loses the context.
//! - `#[rehydrate] fn name(&mut self, context: &[u8])` takes that context on the node the
//!   grain moved to, before `#[activate]`; a panic loses the context, and the grain starts
//!   from its persisted state. Neither hook may be `async`.
//! - `parallel` runs shared turns as parallel tasks instead of interleaving them on the
//!   activation's task.
//! - `unconfirmed` turns the output gate off: replies and one-way messages leave before the
//!   turn's commit, so a caller may see an effect that a failed commit then undoes.
//! - `local` keeps every call on its node: arguments and results need not be codec values,
//!   and a call from another node fails with [`CallError::Unavailable`].
//! - `prefer_local` activates the grain on the node of the call that activates it, as its
//!   Shard Owner places it ([`Placement::PreferLocal`]); the owner can move it later
//!   ([`Node::migrate`]). Not with `local`.
//! - `least_loaded` activates the grain on the active node that its Shard Owner placed the
//!   fewest grains on ([`Placement::LeastLoaded`]); otherwise as `prefer_local`, and not
//!   with it.
//! - `immovable` keeps a `prefer_local` or `least_loaded` grain where it was placed: the
//!   owner refuses to migrate it.
//!
//! The grain type must be `Default + Send + Sync + 'static`. `<Name>Request` and `<Name>Ref`
//! are `pub`, so argument, return and error types must be visible wherever the grain is.
//!
//! # `#[interface]` and `implements`
//!
//! A grain that declares its methods with ids, as above, is its own interface: whoever
//! calls it links its implementation. To call a grain type without it, declare the
//! interface as a trait, usually in a crate of its own that servers, clients and calling
//! grains share:
//!
//! ```
//! #[raftor::interface(id = 0x1001, version = 1, grain = 1)]
//! pub trait Counter {
//!     /// Add `amount` and return the sum.
//!     #[method(id = 1)]
//!     fn add(&self, amount: u64) -> u64;
//! }
//! ```
//!
//! `#[raftor::interface(id = n, version = n, grain = n, local)]` takes the interface id,
//! its version (1 by default), the grain type id its calls go to, and `local` as above.
//! Methods take `&self`, owned arguments and no context, and carry `#[method(id = n)]` or
//! `#[method(id = n, one_way)]`. The trait becomes `<Trait>Request` and `<Trait>Ref`, with
//! the trait's visibility; it is not itself implemented.
//!
//! The grain implements it with `#[raftor::grain(implements = path::Trait, …)]` on its
//! `impl` block. Its methods carry a bare `#[method]` and are bound by name; each takes the
//! context of the turn kind it picks, and arguments of the interface's types in the
//! interface's order. A missing method, an extra one, or another argument or reply type
//! does not compile. The grain takes the interface's ids, version and `local`, and accepts
//! `type_id` (checked against the interface's `grain`), `min_version`, `state` and the
//! other flags. [`Node::get`], [`Client::get`] and the contexts' `get` hand out
//! `<Trait>Ref` alike; a client registers nothing.
//!
//! # Features
//!
//! - `server` (default): [`Node`], [`Server`] and what they need: the cluster's control
//!   plane, storage, networks and the admin endpoint. An interface crate or a client takes
//!   `raftor = { default-features = false }`, which keeps the macros, [`Client`], the
//!   built-in [`session`] grain and the types they use, without openraft, fjall or hyper.
//! - `otlp` (default): OTLP export of spans and metrics, and trace context across nodes.
//! - `postgres`, `quic`, `sql`, `wasm`: [`PostgresStorage`], QUIC
//!   addresses, SQL on the admin endpoint and WebAssembly grains; each implies `server`.
//! - `tower`: [`Client`] as a `tower_service::Service<RemoteCall>`, so that tower's layers
//!   can wrap its encoded calls. Off by default.

#![forbid(unsafe_code)]

pub use raftor_activation::Config;
pub use raftor_activation::ExclusiveContext;
pub use raftor_activation::FencingToken;
pub use raftor_activation::GrainKind;
pub use raftor_activation::Host;
pub use raftor_activation::MemoryStorage;
pub use raftor_activation::Reference;
pub use raftor_activation::SharedContext;
pub use raftor_domain::BoxFuture;
pub use raftor_domain::CallChain;
pub use raftor_domain::CallError;
pub use raftor_domain::Epoch;
pub use raftor_domain::Etag;
pub use raftor_domain::GrainId;
pub use raftor_domain::GrainKey;
pub use raftor_domain::GrainStorage;
pub use raftor_domain::GrainTypeId;
pub use raftor_domain::InterfaceId;
pub use raftor_domain::MethodId;
pub use raftor_domain::StorageError;
pub use raftor_domain::Uuid;
pub use raftor_domain::control::CodeDigest;
pub use raftor_domain::control::ControlView;
pub use raftor_domain::control::NodeId;
pub use raftor_domain::control::Versions;
pub use raftor_domain::lease::Lease;
pub use raftor_domain::quarantine;
pub use raftor_domain::reminder;
pub use raftor_domain::reminder::ReminderStorage;
pub use raftor_domain::remote::Placement;
pub use raftor_domain::remote::RemoteCall;
pub use raftor_domain::storage::Stored;
pub use raftor_macros::Message;
pub use raftor_macros::grain;
pub use raftor_macros::interface;
pub use raftor_rt::Runtime;
pub use raftor_rt::RuntimeRef;
pub use raftor_rt::SimRuntime;
pub use raftor_rt::TokioRuntime;
#[cfg(feature = "server")]
pub use raftor_storage::FjallStorage;
#[cfg(feature = "postgres")]
pub use raftor_storage_postgres::PostgresStorage;
pub use raftor_transport::TrafficKind;
pub use raftor_transport::security;

pub use crate::client::Client;
pub use crate::client::ClientBuilder;
pub use crate::client::SETUP_LIMIT;
#[cfg(feature = "server")]
pub use crate::gateway::CLIENT_IDLE_LIMIT;
#[cfg(feature = "server")]
pub use crate::gateway::CLIENT_IN_FLIGHT;
#[cfg(feature = "server")]
pub use crate::gateway::CLIENTS_SETTING_UP;
#[cfg(feature = "server")]
pub use crate::gateway::MAX_CLIENTS;
#[cfg(feature = "server")]
pub use crate::network::AddressBook;
#[cfg(feature = "server")]
pub use crate::network::Dial;
#[cfg(feature = "server")]
pub use crate::network::Listener;
#[cfg(feature = "server")]
pub use crate::network::MemoryNetwork;
#[cfg(feature = "server")]
pub use crate::network::Network;
#[cfg(feature = "server")]
pub use crate::network::RaftConnection;
#[cfg(feature = "server")]
pub use crate::network::RaftNetwork;
#[cfg(feature = "server")]
pub use crate::network::TcpNetwork;
#[cfg(feature = "server")]
pub use crate::node::Node;
#[cfg(feature = "server")]
pub use crate::node::NodeBuilder;
#[cfg(feature = "server")]
pub use crate::server::ConfigError;
#[cfg(feature = "server")]
pub use crate::server::Server;
#[cfg(feature = "server")]
pub use crate::server::ServerConfig;
#[cfg(feature = "server")]
pub use crate::server::ServerError;
#[cfg(feature = "server")]
pub use crate::server::membership_addresses;

// The grain macros name `::raftor`, which the built-in session grain needs here too.
extern crate self as raftor;

mod client;
#[cfg(feature = "server")]
mod gateway;
#[cfg(feature = "server")]
mod network;
#[cfg(feature = "server")]
mod node;
#[cfg(feature = "server")]
mod server;
pub mod session;
#[cfg(feature = "wasm")]
pub mod wasm;

/// What generated code refers to. Not part of the public API.
#[doc(hidden)]
pub mod __private {
    pub use raftor_activation::ExclusiveContext;
    pub use raftor_activation::Grain;
    pub use raftor_activation::GrainRef;
    pub use raftor_activation::Reference;
    pub use raftor_activation::Replier;
    pub use raftor_activation::Reply;
    pub use raftor_activation::SharedContext;
    pub use raftor_activation::reply;
    pub use raftor_activation::reply_ok;
    pub use raftor_activation::wire;
    pub use raftor_codec as codec;
    pub use raftor_domain::BoxFuture;
    pub use raftor_domain::CallError;
    pub use raftor_domain::GrainId;
    pub use raftor_domain::GrainTypeId;
    pub use raftor_domain::InterfaceId;
    pub use raftor_domain::MethodId;
    pub use raftor_domain::TurnKind;
    pub use raftor_domain::remote::Placement;
}
