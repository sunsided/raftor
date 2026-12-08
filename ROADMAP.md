# Roadmap

Status as of 2026-12-06 (steps 1 to 4 done; repository hardened: Taskfile, CI, High-assurance lints, fuzzing, REUSE). Next steps revised 2026-12-04. Direction: [ADR 0001](docs/adr/0001-orleans-style-virtual-actors.md)
and [ADR 0002](docs/adr/0002-raft-for-directory-and-membership.md).

## Current state

| Part | State |
|---|---|
| `examples` (package `raftor-examples`) | The `account` and lobby examples: `account`, `lobby-server` and `lobby-client` binaries, and a lobby gateway test |
| `raftor-raft-store` | fjall Raft log storage (vote, committed, purge), ported from openraft's `log-fjall` example; openraft's storage suite, a reopen test and a proptest model test; `inline_io` mode for simulation |
| `raftor-rt` | `Runtime` interface (time, spawn, randomness) with tokio and simulation adapters |
| `raftor-codec` | Field-tagged encoding (protobuf wire types) behind `#[derive(raftor::Message)]`; proptest round trips and schema evolution |
| `raftor-domain` | Grain ids, `CallError`, turn admission and deadlock rules, `GrainStorage` contract, quarantine policy, control-plane state machine (membership, shard table, epochs) |
| `raftor-control` | openraft state machine over the control-plane state (commands, rejections, postcard snapshots saved next to the log); `ControlView` for other features; `RaftLease`, the node Lease renewed by contact with the leader |
| `raftor-membership` | Node id kept in the data directory; `Discovery` with static-list and DNS providers; `join_or_bootstrap` at startup; `leave` before exit; `maintain` on the leader: voter count, dead nodes, removing nodes that left |
| `raftor-balancing` | `run`: the leader balances by load (calls per shard, which members report), splits busy shards, and evens out shard counts while the cluster is idle; one move at a time |
| `raftor-handoff` | `run`: the leader ends each Handoff once its shard has been moving for the drain period, gives a dead node's shards to live nodes under new Epochs, and hands off a leaving node's shards |
| `raftor-routing` | `Router`: a grain's Shard Owner, Epoch and table version from the committed control state; `refresh` waits for a newer version; `Outbound` sends calls for grains owned elsewhere to their owner, retries a stale route once and waits out a Handoff; `Inbound` admits only requests routed by the current table and answers "moving" during a Handoff |
| `raftor-transport` | Length-delimited frames; `Message`, a fixed binary layout of calls (route, deadline, call chain, trace context) and answers; `Client` pipelines calls on one stream, `serve` answers them concurrently; the handshake refuses peers of other protocols, clusters or grain types |
| `raftor-activation` | Arena with task-on-demand activations, exclusive/shared/parallel turns with writer preference, staged state and output gate, poisoning, quarantine, idle deactivation, timers, in-memory storage; shuttle-checked |
| `raftor` + `raftor-macros` | `Node::builder()`, `#[raftor::grain]`, generated `<Name>Ref` proxies, `Account` example; `MemoryNetwork` and `NodeBuilder::cluster` for nodes in one process |
| `raftor-telemetry` | `tracing` subscriber setup; turn spans carry grain, type, method and kind |
| `tests/sim` | Three-node control plane (openraft, fjall log, `raftor-control` state machine) on turmoil, replicating bootstrap and joins under faults; leases under partitions; grain nodes routed by each host's control node; a graceful Handoff; crash reassignment; seeds reproduce runs |
| Control plane, network transport, durable grain storage | Not started |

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
1. ~~**Single-node grain runtime on a thin `Runtime` interface, no Raft.**~~ Done
   2026-12-06. `raftor-rt`, `raftor-codec`, `raftor-domain`, `raftor-activation`,
   `raftor-macros` and `raftor`, with:
   - the `Account` example grain (`examples/account`) and a
     `#[grain(parallel)]` grain whose shared turns meet on separate threads;
   - output-gate, `persist`, failed-commit, panic → poison → reload, quarantine, idle
     deactivation and timer tests under tokio's paused clock (`crates/app/raftor/tests/it`);
   - writer preference and deadlock tests; `trybuild` tests that shared turns cannot call
     `state_mut` or mutate the grain;
   - a turmoil test of the example grain;
   - a criterion baseline (`benches/calls.rs`): about 6.7 µs per local call, shared or
     exclusive, and about 165 k exclusive calls/s spread over 100 grains (2026-12-06, one
     developer laptop);
   - the import-rule test for the tiers (`crates/app/raftor/tests/tiers.rs`).

   Decisions on the way are amendments of ADRs 0005, 0006, 0008 and 0011 dated 2026-12-06.
2. ~~**Simulation harness and telemetry** (ADR 0012).~~ Done 2026-12-06:
   - `tests/sim` runs a three-node openraft cluster over turmoil. It covers an isolated
     leader, crash and restart, and links that drop 20 % of messages, each under four
     seeds. After every step it checks election safety; at the end, that the cluster
     converged and no acknowledged write was lost.
   - Nodes keep their Raft log in `raftor-raft-store` (fjall), reopened from disk after a
     crash. The store's `inline_io` mode completes writes on the calling task, since
     completions from other threads arrive at host-dependent simulation steps.
   - A seed reproduces a run exactly, which a test checks. Three fixes were needed: the
     sim's type config draws openraft's randomness from the seed (`DeterministicRng`;
     before, election timeouts came from the OS), the log store completes inline, and the
     workspace builds with `--cfg tokio_unstable` (`.cargo/config.toml`, CI `RUSTFLAGS`).
   - The sim uses openraft's standard leader ids (one leader per term). Its default,
     `leader_id_adv`, allows several leaders per term, which the election-safety check
     reported as a violation once timeouts became seeded.
   - A proptest model test checks `raftor-raft-store`, including reopening the store.
   - shuttle explores schedules of the arena protocol (`raftor-activation/tests/shuttle.rs`,
     a CI step): racing callers and an idle sweeper must not lose a wakeup, overlap
     turns, run two activations of a grain, or lose a commit.
   - `raftor-telemetry` installs the `tracing` subscriber (`RAFTOR_LOG`); turns run in spans.
   - Moved to step 6: OpenTelemetry export, trace context in the message header, and
     per-grain-type metrics, which need a serving node binary to be useful. With step 6: a
     docker compose cluster with Toxiproxy for black-box fault tests of the real binary.
3. **Control plane** (ADR 0010): ~~the in-memory membership and shard-table state machine in
   `raftor-domain`~~ (done: `raftor_domain::control`), ~~with its last snapshot persisted
   next to the log in fjall~~ (done: `raftor_raft_store::SnapshotStore`); ~~`raftor-control`~~ (done: the state machine,
   run by the turmoil simulation; the network plugs in through openraft's
   `RaftNetworkFactory`, the in-memory one comes with step 4); ~~bootstrap, Discovery and join in
   `raftor-membership`~~ (done: `join_or_bootstrap`, run by the turmoil simulation); ~~voter
   maintenance and dead-node detection~~ (done: `maintain`, run by the simulation). (The
   fjall log store is done; RocksDB and `raftor-memstore` are gone.)
4. ~~**Multi-node in one process**~~ Done 2026-12-06; the simulation runs a grain node on
   every host, routed by that host's control node (`tests/sim/tests/routing.rs`):
   ~~`raftor-routing` with epoch-checked requests and route
   caching~~ (done: `Router` reads routes from the committed control state; requests carry
   shard, Epoch and table version, `Inbound` rejects a mismatch with its table version,
   waiting first for a newer sender within the call's time, and `Outbound` retries once)
   over an in-memory transport (done: `raftor::MemoryNetwork`, behind the domain's
   `Remote` and `Transport` traits; calls carry their call chain and remaining time, so a
   cycle across nodes fails with `Deadlock`; trace context waits for step 6). Calls and
   replies are serialized with `raftor-codec` already here (done: generated
   `encode_call`/`call_encoded`, `Node::call_encoded`; enums derive codec values), so the
   TCP transport (step 6) only swaps the pipe; a stale-route rejection stays internal and
   surfaces as `CallError::Unavailable` if the one retry also fails. ~~Leases, with their
   period and drift bound fixed against the Raft election timeout (ADR 0004 amendment)~~
   (done: `RaftLease` in `raftor-control`, `HostBuilder::lease` fences the host while the
   lease is lost; `L` = 2 s, `D` = 3 s; `Server` installs it with `L` = 3 s, `D` = 2 s,
   issue #135), and with crash reassignment waiting for lease
   expiry (ADR 0010 amendment; with step 5, since declaring a node dead does not move its
   shards yet).
5. ~~**Fencing and Handoff**~~ (ADRs 0003, 0004) Done 2026-12-06: ~~epoch-conditional writes~~ (done in the
   storage contract and its conformance suite; activations write under their shard's
   Epoch), ~~graceful Handoff~~ (done: `raftor-handoff`, "moving" replies, drained
   activations; `tests/sim/tests/handoff.rs`), ~~crash Handoff~~ (done: the leader
   reassigns a dead node's shards; `tests/sim/tests/crash.rs`), ~~split by admin command~~
   (done: `ControlNode::split`; `tests/sim/tests/split.rs`),
   ~~count-based balancing~~ (done: `raftor-balancing`; `tests/sim/tests/balancing.rs`),
   ~~graceful leave~~ (done: `raftor_membership::leave`; `tests/sim/tests/leave.rs`; the
   binary calls it on SIGTERM once it serves, with step 6). ~~Fencing verified~~ (done: a
   stateright model of Handoff fencing over the shared `check_write` rule,
   `raftor-domain/tests/fencing_model.rs`, which also shows that dropping the Epoch fence
   or the output gate breaks it; a partition simulation in which a stale owner keeps
   receiving calls after its shard moved, `tests/sim/tests/fencing.rs`).
6. **Real network** (ADR 0009): `raftor-transport` with TCP (~~framing and the message
   header~~ done: `Message`, pipelined `Client` and `serve`), ~~rustls~~ (done: mutual TLS
   from PEM files, ring provider), ~~the handshake~~
   (done: `initiate`/`accept` refuse other protocols, clusters and grain types), ~~the
   `tls`/`mesh`/`insecure_dev` modes~~ (done: `security::resolve`; the binary checks them
   at startup once it serves), ~~interface version checks~~ (done: `Message` format 2
   carries the interface id and version; a mismatch answers `VersionMismatch`), ~~grain
   calls over TCP~~ (done: `TcpNetwork`, next to `MemoryNetwork`; the three-process run
   comes with the binary), ~~Raft over the transport~~ (done: `RaftNetwork` and
   `serve_raft`, cluster traffic on the same port), the serving binary (#99) and optional
   split ports.
7. **Durable state** (ADR 0007): fjall provider (single node), `raftor-storage-postgres`,
   ~~reminders~~ (done: `register_reminder` and a `#[reminder]` hook; stored beside Grain
   State by `ReminderStorage`, fired by each node for the grains it serves).
8. **Later:** per-shard directory and placement policies, Migration, load-aware balancing and
   automatic splits, foca failure detection, version-aware routing, external clients via
   gateways, FoundationDB provider, replicated-shard storage tier, thread-per-core, WASM
   grains, dashboard and SQL introspection, an iceoryx2 same-host transport if benchmarks
   call for it (ADR 0014), and a patent freedom-to-operate check before shipping any code
   ported from Orleans.

## Known gaps in existing code

- `RAFT_LOGSTORAGE.md` describes the removed RocksDB store and memstore. It is kept for
  background only.
- Release automation (crates.io, changelogs) is not set up; every crate has
  `publish = false` until an API is ready to publish.
- Not built in step 1, to be placed in later steps:
  - per-grain-type cancellation grace periods, and deadlines that shrink along a call
    chain (a call made inside a turn gets a fresh `call_timeout`);
  - timers declared shared, and an activation cap with eviction;
  - a system lane in the mailbox, which comes with Graceful Handoff (ADR 0013, amended).
- `raftor-control` has no network of its own: the turmoil network lives in `tests/sim`, and the in-memory transport comes with
  step 4.
- A node declared dead stays dead: when it comes back, its control state lists it, so it
  neither rejoins nor regains a vote. Reviving it needs a command of its own. Until then,
  an operator wipes its data directory so it joins as a new node.
- A Handoff's drain period is fixed time, not the owner's confirmation; a turn running
  past it is fenced by Epoch rather than awaited. A call that arrives at an activation
  being retired, because its shard came back meanwhile, runs on the old state and fails
  its commit if the state moved on.
- One lock per grain type guards every activation's queue; the benchmark is the baseline to
  beat if it becomes a bottleneck.
