//! TCP through the operating system's network stack, the only place outside tests that
//! opens sockets (ADR 0012).
//!
//! Simulations do not use it: turmoil brings its own sockets.

pub use tokio::net::TcpListener;
pub use tokio::net::TcpStream;
