# Roadmap

Status as of 2026-10-22; next steps revised 2026-12-04. Direction: [ADR 0001](docs/adr/0001-orleans-style-virtual-actors.md)
and [ADR 0002](docs/adr/0002-raft-for-directory-and-membership.md).

## Current state

| Part | State |
|---|---|
| `bins/raftor` | Hello-world stub |
| `raftor-memstore` | Raft log storage only; no state machine, no tests |
| `raftor-raft-store` | fjall Raft log storage (vote, committed, purge), ported from openraft's `log-fjall` example; passes openraft's storage test suite and a reopen test |
| Grain runtime | Not started |
| Control plane (membership, shard table, epochs) | Not started |
| Network transport | Not started |
| Grain state storage | Not started |

## Next steps

Design: [`docs/research/orleans-to-rust.md`](docs/research/orleans-to-rust.md), ADRs
0002–0014 in [`docs/adr/`](docs/adr/), and
[`docs/research/orleans-history-and-licensing.md`](docs/research/orleans-history-and-licensing.md)
for licensing and Orleans' version history. No actor framework is used (ADR 0013), and
iceoryx2 is deferred (ADR 0014).

0. **Workspace** (ADR 0011, amended 2026-12-04):
   - ~~list tier directories in `members`~~ (done: `crates/platform/*`; add each tier as
     it gets its first crate);
   - ~~add CI with fmt, clippy and test~~ (done: `.github/workflows/ci.yml`);
   - ~~pin openraft to a release tag~~ (done: 0.10.2 from crates.io).

   Crates are created when their code lands. The import-rule test waits until two tiers hold
   real code.
1. **Single-node grain runtime on a thin `Runtime` interface, no Raft.**
   - Crates: `raftor-rt` (time, spawn and randomness, with a tokio adapter and a minimal
     turmoil adapter), `raftor-domain` (ids, `CallError`, turn and gate rules, the
     `GrainStorage` trait), `raftor-codec`, `raftor-activation` (arena, scheduler, in-memory
     storage provider), `raftor-macros`, `raftor`.
   - The `Runtime` interface comes first because idle deactivation and deadlines need time,
     and ADR 0012 rejects retrofitting it.

   Done when:
   - an `Account` example grain works with exclusive and shared turns, plus one grain using
     `#[grain(parallel)]`;
   - staged state commits through the in-memory provider, and tests show the output gate
     holding replies until the commit;
   - shared turns cannot reach `ctx.state_mut()`, and this is checked by a compile-fail test;
   - writer preference is tested: a queued exclusive turn is not starved;
   - timers run as exclusive turns;
   - the panic → poison → reload path, quarantine, and idle deactivation (under simulated
     time) are tested;
   - one turmoil test runs the example grain;
   - a criterion benchmark records local call latency and throughput as a baseline.
2. **Simulation harness and telemetry** (ADR 0012).
   - Done:
     - `tests/sim` (`raftor-sim`) runs a three-node openraft cluster over turmoil. It covers
       an isolated leader, crash and restart from storage, and links that drop 20 % of
       messages, each under four seeds.
     - After every step it checks election safety. At the end it checks that the cluster
       converged and that no acknowledged write was lost.
     - A proptest model test checks `raftor-raft-store`, including reopening the store.
   - Open:
     - Build with `--cfg tokio_unstable`, so that a seed also fixes how tokio orders tasks.
     - Run the simulation against the fjall store; it uses openraft's in-memory store today.
     - shuttle or loom on the mailbox and arena.
     - `raftor-telemetry`.
   - With step 6: a docker compose cluster with Toxiproxy for black-box fault tests of the
     real binary.
3. **Control plane** (ADR 0010): the in-memory membership and shard-table state machine in
   `raftor-domain`, with its last snapshot persisted next to the log in fjall (ADR 0010
   amendment); `raftor-control`; bootstrap, Discovery and join in `raftor-membership`. Fold
   `raftor-memstore` into `tests/sim`. (The fjall log store is done and RocksDB is gone.)
4. **Multi-node in one process**: `raftor-routing` with epoch-checked requests and route
   caching over an in-memory transport. Leases, with their period and drift bound fixed
   against the Raft election timeout (ADR 0004 amendment), and with crash reassignment
   waiting for lease expiry (ADR 0010 amendment).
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
   grains, dashboard and SQL introspection, an iceoryx2 same-host transport if benchmarks
   call for it (ADR 0014), and a patent freedom-to-operate check before shipping any code
   ported from Orleans.

## Known gaps in existing code

- `raftor-raft-store` encodes entries and metadata as JSON (from the upstream example);
  ADR 0008 asks for postcard with a format-version byte in the Raft log.
- `raftor-memstore` has no state machine and does not run openraft's test suite.
- `RAFT_LOGSTORAGE.md` describes the retired RocksDB store and is kept for background only.
- pre-commit runs only `rustfmt`; clippy and tests run in CI only.
