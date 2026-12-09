---
status: accepted
---

# Tiered crate layout with contracts in the domain crate

The workspace is organized in four tiers, as crates from the start:
`crates/platform/<name>`, `crates/domain/<name>`, `crates/features/<name>` and
`crates/app/<name>`, plus `bins/raftor` and `tests/sim`; every package is named `raftor-<name>`.

- **platform**: generic infrastructure with no Raftor concepts: `raftor-rt`, `raftor-codec`,
  `raftor-transport`, `raftor-telemetry`, `raftor-storage`, `raftor-storage-postgres`,
  `raftor-raft-store`.
- **domain**: `raftor-domain`, pure logic without I/O: ids, keys, the stable Grain Id hash,
  shard ranges and shard lookup, epochs, the
  control-plane state machine, turn and gate rules, `CallError`, and the traits through which
  features collaborate.
- **features**: `raftor-activation`, `raftor-routing`, `raftor-handoff`, `raftor-reminders`,
  `raftor-membership`, `raftor-control`, `raftor-balancing`.
- **app**: `raftor` (public facade, `Node::builder`) and `raftor-macros`.

Platform never depends on domain. Domain does no I/O. Feature crates never depend on each
other: every contract between them is a trait in `raftor-domain`, and `raftor` wires
implementations together. Modules are written as `<name>.rs` plus `<name>/`, never `mod.rs`.
A CI test checks these rules against both `Cargo.toml` dependencies and `use` paths.

## Considered Options

- **Folders first, crates later.** Rejected: we want the tier rules enforced by the compiler
  from the start.
- **Crates by technical concern without tiers.** Rejected: the file list would not show which
  tier a change touches.
- **Allowed feature-to-feature dependencies.** Rejected: the graph tangles quickly.

## Amendments

- 2026-12-04: Crates are created when their first code lands, not up front. The tier
  directories and rules stay the target. Roadmap step 1 starts with `raftor-rt` (platform),
  `raftor-codec` (platform), `raftor-domain`, `raftor-activation` (features), `raftor`
  and `raftor-macros` (app). The import-rule test arrives once two tiers hold real code.
  Compile-time enforcement still holds for every crate that exists.
- 2026-12-04: The workspace `members` lists each tier directory that holds crates
  (`crates/platform/*`, …), because `crates/*` does not reach nested tier directories, and
  `crates/*/*` would also match the `src` folders of untiered crates.
- 2026-12-04: The grain storage contract (`GrainStorage`, `Etag`) is a trait in
  `raftor-domain`, because it uses Grain Id and epoch. The in-memory provider lives in
  `raftor-activation` until a second provider exists. Providers are then feature-tier crates
  (`raftor-storage-fjall`, `raftor-storage-postgres`), not platform crates.
- 2026-12-04: `raftor-memstore` and `raftor-rocksstore` stay outside the tiers until they are
  retired (ADR 0010). Both are retired as of 2026-12-06; every workspace crate is now tiered
  apart from `bins/raftor` and `tests/sim`.
- 2026-12-06: The node binary's package is `raftor-bin` (binary name `raftor`), because the
  facade crate owns the package name `raftor`. The import-rule test exists:
  `crates/app/raftor/tests/tiers.rs` checks manifest dependencies and every `raftor_*`
  identifier in each tiered crate's sources. New tiered crates opt into
  `[workspace.lints]` (pedantic clippy, `missing_docs`, no `mod.rs`); older crates opt in
  when they are reworked.
- 2026-12-08: The stub `bins/raftor` (`raftor-bin`) is gone: it only installed telemetry,
  and nodes run as `account-node` or an application's own binary. The examples move from
  `crates/app/raftor/examples` to a top-level package, `examples` (`raftor-examples`),
  outside the tiers like `tests/sim`. The `raftor` tests and benches still include the
  example grains by path, since depending on the examples package would build `raftor`
  twice.
- 2026-12-09: The lobby example splits into `examples/lobby-api`, the interface that
  servers, clients and other grains share, and `examples/lobby-client`, its own package,
  so the client links neither the grain nor `lobbyism-server` (issue #211). Both stay
  outside the tiers, as `examples` does.
- 2026-12-09: `raftor` has a `server` feature, on by default, which gates `Node`, `Server`
  and their dependencies: control, routing, membership, balancing, handoff, replica,
  storage, openraft, fjall and hyper (issue #211). Interface crates and clients build it
  without, as `lobby-api` and `lobby-client` do; the workspace's `raftor` dependency has
  default features off, and members that run nodes ask for `server`. CI runs clippy on
  that build too.
- 2026-12-10: The repos example adds `examples/repos-api` and `examples/repos-client`
  in the same way: an interface crate and a client package, both lean, outside the tiers
  and in CI's lean clippy run.
