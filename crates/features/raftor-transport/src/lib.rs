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
//! socket. The handshake, security modes and the per-kind connections come next (E6).

#![forbid(unsafe_code)]

mod connection;
mod frame;
mod message;

pub use crate::connection::Client;
pub use crate::connection::Handler;
pub use crate::connection::MAX_IN_FLIGHT;
pub use crate::connection::serve;
pub use crate::frame::MAX_FRAME;
pub use crate::frame::read_frame;
pub use crate::frame::write_frame;
pub use crate::message::DecodeError;
pub use crate::message::FORMAT;
pub use crate::message::Message;
pub use crate::message::TraceContext;
