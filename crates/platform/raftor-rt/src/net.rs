//! TCP through the operating system's network stack. Only the runtime crate declares it,
//! and only app crates use it (ADR 0012). No other tier opens sockets.
//!
//! Simulations do not use it: turmoil brings its own sockets.

/// A listening TCP socket. Only app crates use it, which `tests/tiers.rs` checks.
pub use tokio::net::TcpListener;
/// A connected TCP socket. Only app crates use it, which `tests/tiers.rs` checks.
pub use tokio::net::TcpStream;
