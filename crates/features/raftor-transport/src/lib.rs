//! Raftor's network transport (ADRs 0008 and 0009, ROADMAP step 6).
//!
//! Nodes exchange [`Message`]s in length-delimited frames over long-lived streams. One
//! connection carries many calls at once: each call has an id, and its answer comes back
//! with the same id, in any order ([`Client`], [`serve`]).
//!
//! ```mermaid
//! sequenceDiagram
//!     participant C as Client
//!     participant S as serve
//!     C->>S: Call 1
//!     C->>S: Call 2
//!     S-->>C: Answer 2
//!     S-->>C: Answer 1
//! ```
//!
//! The stream is any `AsyncRead + AsyncWrite`: TCP, TLS on top of it, or a simulated
//! socket. Every connection opens with a handshake ([`initiate`], [`accept`]) that keeps
//! nodes of other clusters, protocol versions or grain types apart. Before it, the
//! [`security`] mode protects the stream: mutual TLS by default.

#![forbid(unsafe_code)]

mod connection;
mod frame;
pub mod gateway;
mod handshake;
mod message;
pub mod security;

pub use crate::connection::Client;
pub use crate::connection::Exchange;
pub use crate::connection::Handler;
pub use crate::connection::MAX_IN_FLIGHT;
pub use crate::connection::Members;
pub use crate::connection::Serves;
pub use crate::connection::Streams;
pub use crate::connection::serve;
pub use crate::connection::serve_exchange;
pub use crate::connection::serve_streams;
pub use crate::frame::MAX_FRAME;
pub use crate::frame::read_frame;
pub use crate::frame::write_frame;
pub use crate::handshake::Hello;
pub use crate::handshake::PROTOCOL;
pub use crate::handshake::Refusal;
pub use crate::handshake::TrafficKind;
pub use crate::handshake::accept;
// For tests and the fuzz target only: production code uses `initiate` and `accept`,
// which check what they decode.
#[doc(hidden)]
pub use crate::handshake::decode as decode_hello;
#[doc(hidden)]
pub use crate::handshake::encode as encode_hello;
pub use crate::handshake::initiate;
pub use crate::message::DecodeError;
pub use crate::message::FORMAT;
pub use crate::message::Message;
pub use crate::message::TraceContext;
