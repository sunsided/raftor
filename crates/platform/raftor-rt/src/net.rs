//! TCP through the operating system's network stack, the only place outside tests that
//! opens sockets (ADR 0012). Of the other crates, only app crates use it.
//!
//! Simulations do not use it: turmoil brings its own sockets.

/// A listening TCP socket. Only app crates use it, which `tests/tiers.rs` checks.
pub use tokio::net::TcpListener;
/// A connected TCP socket. Only app crates use it, which `tests/tiers.rs` checks.
pub use tokio::net::TcpStream;
