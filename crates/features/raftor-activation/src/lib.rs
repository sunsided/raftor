//! Raftor's activation layer (ADRs 0005, 0006, 0013).
//!
//! A [`Host`] keeps one arena of activations per registered [`Grain`] type. An activation
//! has no task of its own while idle: a task is spawned when its first message arrives,
//! drains the queue and exits (task-on-demand).
//!
//! ```mermaid
//! flowchart LR
//!     Ref[GrainRef::call] -->|enqueue, spawn if idle| Arena
//!     Arena -->|admit head turn| Task[activation task]
//!     Task -->|exclusive: &mut grain, staged state| Commit[commit point]
//!     Task -->|shared: &grain, read-only state| Reply
//!     Commit -->|output gate opens| Reply
//!     Commit -->|failure| Poison[poison: drop, reload on next call]
//! ```
//!
//! Turn rules live in [`raftor_domain::turn`]: exclusive turns run alone, shared turns
//! overlap, and a queued exclusive turn stops new shared turns from starting.

#![forbid(unsafe_code)]

mod activation;
mod arena;
mod context;
mod grain;
mod host;
mod kind;
mod metrics;
mod outbox;
mod reminders;
mod storage;
mod sync;
pub mod wire;

pub use crate::context::ExclusiveContext;
pub use crate::context::FencingToken;
pub use crate::context::SharedContext;
pub use crate::grain::Grain;
pub use crate::grain::Replier;
pub use crate::grain::Reply;
pub use crate::grain::reply;
pub use crate::grain::reply_ok;
pub use crate::host::Config;
pub use crate::host::GrainRef;
pub use crate::host::Host;
pub use crate::host::HostBuilder;
pub use crate::host::Reference;
pub use crate::kind::GrainKind;
pub use crate::storage::MemoryStorage;
