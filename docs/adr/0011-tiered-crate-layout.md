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
