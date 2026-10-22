# Roadmap

Status as of 2026-10-22. Direction: [ADR 0001](docs/adr/0001-orleans-style-virtual-actors.md)
and [ADR 0002](docs/adr/0002-raft-for-directory-and-membership.md).

## Current state

| Part | State |
|---|---|
| `bins/raftor` | Hello-world stub |
| `raftor-memstore` | Raft log storage only; no state machine, no tests |
| `raftor-rocksstore` | Log storage and a placeholder key/value state machine, adapted from the openraft example; passes openraft's storage test suite |
| Grain runtime | Not started |
| Control plane (membership, shard table, epochs) | Not started |
| Network transport | Not started |
| Grain state storage | Not started |

## Next steps

Design: [`docs/research/orleans-to-rust.md`](docs/research/orleans-to-rust.md) and ADRs
0002–0012 in [`docs/adr/`](docs/adr/).

0. **Workspace layout** (ADR 0011). Create the tiered crate skeleton under
   `crates/{platform,domain,features,app}`, the import-rule test in CI (Cargo dependencies
   and `use` paths), fmt/clippy/test in CI, and pin openraft to a release tag.
1. **Single-node grain runtime, no Raft.** Crates: `raftor-domain`, `raftor-macros`,
   `raftor-activation`, `raftor-storage` (in-memory), `raftor-codec`, `raftor`.
   Done when:
   - an `Account` example grain works with exclusive and shared turns, plus one grain using
     `#[grain(parallel)]`;
   - staged state commits through the in-memory provider, and tests show the output gate
     holding replies until the commit;
   - the panic → poison → reload path and idle deactivation are tested;
   - a criterion benchmark records local call latency and throughput as a baseline.
2. **`Runtime` interface and simulation harness** (ADR 0012): `raftor-rt` with tokio and
   turmoil adapters, `tests/sim`, `raftor-telemetry` with tracing, OpenTelemetry and metrics.
3. **Control plane** (ADR 0010): `raftor-raft-store` on fjall passing openraft's storage test
   suite; the in-memory membership and shard-table state machine in `raftor-domain`;
   `raftor-control`; bootstrap, Discovery and join in `raftor-membership`. Retire
   `raftor-rocksstore` and fold `raftor-memstore` into `tests/sim`.
4. **Multi-node in one process**: `raftor-routing` with epoch-checked requests and route
   caching over an in-memory transport; leases.
5. **Fencing and Handoff** (ADRs 0003, 0004): epoch-conditional writes, graceful and crash
   Handoff, split by admin command, count-based balancing (`raftor-balancing`), drain on
   SIGTERM.
6. **Real network** (ADR 0009): `raftor-transport` with TCP, rustls, the handshake, the
   `tls`/`mesh`/`insecure_dev` modes and optional split ports.
7. **Durable state** (ADR 0007): fjall provider (single node), `raftor-storage-postgres`,
   `raftor-reminders`.
8. **Later:** per-shard directory and placement policies, Migration, load-aware balancing and
   automatic splits, foca failure detection, version-aware routing, external clients via
   gateways, FoundationDB provider, replicated-shard storage tier, thread-per-core, WASM
   grains, dashboard and SQL introspection.

## Known gaps in existing code

- `raftor-rocksstore` panics instead of returning errors: opening the database
  (`src/lib.rs`), loading the snapshot at startup, column family lookups, and an
  `assert_eq!` in `append`.
- `append` writes entries one by one without a `WriteBatch`, so a multi-entry append is
  not atomic.
- The state machine is fully in memory and snapshotted as a single JSON blob; JSON is
  used for all serialization.
- `raftor-memstore` has no state machine and does not run openraft's test suite.
- `RAFT_LOGSTORAGE.md` describes production hardening (Phase 2 code samples) that is not
  implemented.
- openraft 0.10 is still alpha (0.10.0-alpha.37 as of 2026-10); the git dependency tracks
  a branch.
- No CI; pre-commit runs only `rustfmt` (no clippy, no tests). The openraft dependency
  tracks a git branch without a pinned revision.
