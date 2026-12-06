//! Tracing setup for Raftor nodes (ADR 0012).
//!
//! Raftor's crates emit [`tracing`](https://docs.rs/tracing) spans and events: one span per
//! turn, with the grain id, grain type, method id and turn kind. [`init`] installs a
//! subscriber that prints them, filtered by the `RAFTOR_LOG` environment variable in
//! `EnvFilter` syntax (default `info`), for example `RAFTOR_LOG=raftor_activation=debug`.

#![forbid(unsafe_code)]

use std::error::Error;

use tracing_subscriber::EnvFilter;

/// The environment variable that holds the filter.
pub const FILTER_ENV: &str = "RAFTOR_LOG";

/// Install a global subscriber that prints spans and events to stderr, filtered by
/// [`FILTER_ENV`].
///
/// # Errors
///
/// Fails when [`FILTER_ENV`] holds an invalid filter, or when a global subscriber is already
/// installed.
pub fn init() -> Result<(), Box<dyn Error + Send + Sync>> {
    let filter = match std::env::var(FILTER_ENV) {
        Ok(directives) => EnvFilter::try_new(directives)?,
        Err(_) => EnvFilter::new("info"),
    };

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init()
}

#[cfg(test)]
mod tests {
    //! Installation.

    use super::*;

    /// The first installation succeeds; a second one reports the existing subscriber.
    #[test]
    fn installs_once() {
        assert!(init().is_ok());
        assert!(init().is_err());
    }
}
