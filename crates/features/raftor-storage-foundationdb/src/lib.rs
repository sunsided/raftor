//! A FoundationDB Grain State storage provider (ADR 0007, issue #129).
//!
//! [`FoundationDbStorage`] keeps each grain's record under one key. Each operation is one
//! FoundationDB transaction that reads the stored version, applies the shared write rule
//! ([`check_write`](raftor_domain::storage::check_write)) and writes, so the database's
//! serializable transactions make it atomic, and several nodes can share the database.
//!
//! The client links `libfdb_c`, so the provider is built only with `--cfg raftor_fdb`
//! (`task test:foundationdb`); without it this crate is empty.

#[cfg(raftor_fdb)]
mod provider;

#[cfg(raftor_fdb)]
pub use provider::FoundationDbStorage;
