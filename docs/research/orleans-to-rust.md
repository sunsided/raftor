# From Orleans to Raftor

Research synthesis, 2026-10-22. The design in §4 was refined in a design review the same day;
where they differ, the ADRs in [`docs/adr/`](../adr/) (0003–0012) are authoritative.
 Raw reports with sources:
[Orleans internals](sources/orleans-internals.md),
[prior art (Dapr, Durable Objects, Restate, Akka, …)](sources/prior-art.md),
[Rust building blocks](sources/rust-ecosystem.md).
Licensing, Orleans 1.x–9.x history and lessons from other systems:
[`orleans-history-and-licensing.md`](orleans-history-and-licensing.md).
Claims marked *[unverified]* in those reports remain unverified here.

The question: what makes Orleans special, and what does an Orleans-class runtime look like if
Raft is the orchestration layer underneath and everything above it is free to be as ambitious
as needed?

## 1. What makes Orleans special

Orleans (latest 10.4, Oct 2026) has eight load-bearing ideas. Everything else (streams,
transactions, observers, journaled grains, dashboards) is a separable subsystem.

1. **Identity-addressed, always-existing grains.** A reference is a pure function of
   `type/key`. The first call places and activates the grain, idle collection removes it, and
   callers never manage lifecycle or location.
2. **"Where" is decided once and then made sticky.** Placement runs only on first activation;
   the grain directory pins the result. That decouples placement policy from hashing, and is
   what makes migration possible without rehashing.
3. **A totally ordered membership view, local failure detection, self-fencing.** Silos probe
   peers directly (plus indirect probes and Lifeguard-style self-health), suspicions are voted
   into a table with CAS, a single version row totally orders views, and a silo declared dead
   kills itself.
4. **Turn-based execution, non-reentrant by default, scoped opt-in interleaving.**
   `[ReadOnly]`, `[AlwaysInterleave]`, `[MayInterleave]`, and call-chain reentrancy (7.0+).
5. **Storage is a plugin; ETags are the real fence.** State loads before activation, writes
   are explicit, and a conditional write is what stops a duplicate activation from corrupting
   state.
6. **A version-tolerant wire format and versioned interfaces.** Tag-length encoding with
   stable `[Id(n)]` field ids, `[Alias]` type names, and `[Version(n)]` interfaces that allow
   heterogeneous clusters and rolling upgrades.
7. **Cheap local placement plus asynchronous global optimization.** Resource-optimized
   placement (default since 9.2), then live migration (8.2), a communication-graph
   repartitioner (ActOp: top-K edge sketch plus pairwise greedy exchange) and an entropy-based
   rebalancer.
8. **Cancellation and deadlines across calls.** Added late (9.x/10.x), and still cooperative
   only.

## 2. Where Orleans is weak, and what that means for us

| Orleans weakness | Root cause | Raftor answer |
|---|---|---|
| Single activation was only *eventual* for ~10 years. The strong directory is opt-in and experimental, and 10.2 had a duplicate-activation regression | AP-first DHT directory; silos can miss membership views | Raft log gives every node every view, in order. Shard ownership carries an **epoch**, and all writes and effects are fenced by it (§4.2) |
| Call cycles (A→B→A) hang until the 30 s timeout | No deadlock detection | Call-chain ids in the header; **detect cycles and fail fast**, or re-enter when the method opts in (§4.5) |
| An exception leaves partially mutated in-memory state | No turn atomicity | Staged state writes plus "let it crash": a failed turn discards staged writes and the activation is reloaded (§4.4) |
| Deep copy on local calls costs up to 48% | .NET aliasing | Rust ownership: local messages are **moved**, never copied or serialized |
| Membership tops out around 200 silos (serialized table writes) | One CAS row orders all views | Raft orders views; gossip carries liveness and load only (§4.1) |
| Wire format broke twice (3→7, 7→10 not rollable) | Format retrofitted | Field-tagged encoding plus interface versions from day one (§4.7) |
| A blocking grain starves the shared pool and gets its silo voted dead | Cooperative scheduling on one pool | Same risk on tokio. Mitigate with turn budgets, a `spawn_blocking` lane, and health-aware failure detection |
| No FIFO between a sender and a receiver | Forwarding and retries | Per-(sender, target) sequence numbers make FIFO an option (§4.6) |

Prior art shows the same pattern. Gossip or hash-ring ownership (Proto.Actor, Horde, classic
Dapr) and gossip plus split-brain resolver (Akka) all admit duplicate actors under partitions.
Systems that are actually safe either fence at the storage or log layer with epochs (Restate,
Temporal's RangeID, Cloudflare's 3-of-5 write refusal) or run a replica group per partition
(Service Fabric). Dapr uses Raft only for leader election, with in-memory soft state, so it is
not a model for safety.

## 3. Architecture at a glance

```
┌────────────────────────────────────────────────────────────────────┐
│ Grain API: #[grain_interface] traits, GrainRef<T>, Context         │  codegen, ids
├────────────────────────────────────────────────────────────────────┤
│ Activation runtime: arena of activations, task-on-demand turns,     │  turns, gates
│ exclusive/shared handlers, staged state, output gate, passivation   │
├────────────────────────────────────────────────────────────────────┤
│ Routing: GrainId → shard (stable hash) → owner@epoch (cached table) │  1 hop
├────────────────────────────────────────────────────────────────────┤
│ Transport: TCP + rustls, own framing, fixed header + tagged body    │
├──────────────────────────────┬─────────────────────────────────────┤
│ Control plane: openraft       │ Grain state: GrainStorage trait,    │
│ (membership, shard table,     │ CAS on (epoch, version)             │
│  epochs, interface versions)  │ volatile | external | replicated    │
├──────────────────────────────┴─────────────────────────────────────┤
│ Liveness: foca (SWIM) suspects → Raft leader commits                │
└────────────────────────────────────────────────────────────────────┘
```

## 4. Design

### 4.1 Control plane: Raft holds shards, not grains

- **One metadata Raft group per cluster.** 3–5 voters; every other node is a learner, so
  every node replays every view in order (the gap Orleans' docs call out).
- **State machine contents:**
  - members, with node incarnation, roles and supported interface versions;
  - a **shard table** mapping hash ranges to `(owner, epoch)`: 256 ranges at bootstrap,
    split in place by admin command (ADR 0003);
  - durable cluster settings.
- **Never per-grain entries.** Raft writes happen on topology change and rebalancing only.
- **Failure detection proposes, Raft decides.** foca (SWIM + Lifeguard) or Orleans-style
  probing suspects a node. The leader commits `NodeDead` and reassigns its shards, bumping
  each shard's epoch. A node that learns it is dead self-fences (exits), as in Orleans.
- **Small clusters (≤ ~7 nodes)** can skip gossip at first and rely on Raft heartbeats.

### 4.2 Single activation: epochs, fencing, gates

The guarantee: for a given shard epoch, only that epoch's owner can **commit state** or
**release externally visible effects** for a grain in that shard. A deposed owner that has not
yet learned of the change may still compute, but it cannot commit and cannot emit.

1. Every shard has an epoch: the Raft log index of the command that assigned it, so epochs
   increase cluster-wide and survive splits (ADR 0003).
2. Every state write is a conditional write on `(epoch, version)`, and storage rejects stale
   epochs. This generalizes Orleans' ETags (Temporal RangeID, Restate epochs).
3. Every request carries the target `(shard, epoch)` as the sender sees it. Receivers reject
   mismatches and include their newer table version, so senders refresh. Forward at most once.
4. **Output gate** (from Cloudflare Durable Objects): replies and one-way messages of a turn
   that wrote state are held until the conditional write commits; calls that need an answer
   are sent immediately (ADR 0004). If the commit fails, they
   become errors and the activation is dropped.
5. **Node lease:** a node that has not heard from the leader within the lease period stops
   serving. Stored, gated grains don't need it for safety; volatile and ungated grains rely on
   it, which makes their guarantee timing-dependent (ADR 0004).

Opt-outs per grain type, similar to Durable Objects' `allowUnconfirmed`: volatile grains with
no storage skip 2 and 4.

### 4.3 Routing and directory

- `GrainId = (GrainType, Key)`. The shard is the range containing `stable_hash(GrainId)`,
  using a **fixed-seed** hash identical on every node (xxh3). Keep randomized hashers (foldhash) for local maps only.
- **Phase 1: the owner hosts.** The shard owner runs all activations for its shard. One hop,
  no directory at all (Proto.Actor's PartitionActivator, Restate partitions). Rebalancing
  moves shards.
- **Phase 2: the owner is the directory.** The shard owner keeps an in-memory directory of
  where each grain in its shard is activated (Proto.Actor's PartitionIdentityLookup, Orleans'
  new directory). This lets placement put a grain elsewhere (prefer-local, resource-aware,
  co-location) at the cost of up to two hops on a cache miss.
  - On handoff, the old owner seals the shard and transfers the directory snapshot, as in
    Orleans' view-change protocol.
  - After a crash, the new owner rebuilds the directory by asking all nodes. Epochs keep this
    safe either way.
- Senders cache routes, keyed by table version. Invalidation is piggy-backed on replies, as
  Orleans does with `CacheInvalidationHeader`.

### 4.4 Activation runtime

- **No task per actor.** Activations live in a slab/slotmap arena with generational ids, so
  an idle grain costs only its state plus a small header. A tokio task exists only while an
  activation has queued work ("task-on-demand"), and it drains the mailbox and exits.
- **Rust's receiver types encode Orleans' interleaving rules:**
  - `async fn m(&mut self, …)`: exclusive turn (Orleans' default; Restate's exclusive
    handler);
  - `async fn m(&self, …)`: shared, so it may overlap other `&self` turns but never a
    `&mut self` turn (Orleans `[ReadOnly]`; Restate's shared handler).

  Shared turns interleave on the activation's single task, so grains need only `Send`.
  `#[grain(parallel)]` grains (which must be `Sync`) run shared turns in parallel through an
  `Arc`, and an exclusive turn takes `&mut` via `Arc::get_mut` (ADR 0005).
- **Mailbox lanes:** system (deactivate, migrate, cancel) before user messages, as ractor
  does.
- **Staged state and let-it-crash:**
  - State lives behind `ctx.state()` / `ctx.state_mut()`. Mutations mark it dirty, and writes
    are coalesced into one conditional commit at turn end (Durable Objects' write
    coalescing).
  - If a turn returns `Err` the caller gets the error. On a panic or failed commit, the
    activation is poisoned: it is dropped and reloaded from storage on the next call.
  - A poison counter per grain quarantines grains that crash on activation (Golem, OTP
    restart intensity).
- **Passivation:** idle timeout (Orleans: 15 min), an active-activation cap with W-TinyLFU
  eviction (Akka), and memory-pressure shedding (Orleans 9.2).
- **Stateless workers:** local pools, not in the directory, scaled adaptively.

### 4.5 Calls, reentrancy, deadlines, cancellation

- **Header context:** deadline, call-chain id plus a compact chain of grain ids, W3C trace
  context, and a small ambient key/value bag (Orleans `RequestContext`).
- **Deadlocks:** when a request arrives at a busy activation whose current turn is in the
  request's call chain:
  - **fail fast with a `Deadlock` error** instead of waiting for the timeout. There is no
    reentrancy into exclusive turns: `&mut self` is held across every `.await` (ADR 0005);
  - a shared call may enter an activation that is in a shared turn;
  - cap the chain depth (Dapr uses 32).
- **Deadlines** propagate and shrink per hop. Expired queued requests are dropped unexecuted.
- **Cancellation:** Rust futures cancel by being dropped, which is a native advantage, but
  dropping an `&mut self` turn mid-await can leave in-memory state half-mutated.
  - Shared (`&self`) turns can be hard-cancelled.
  - Exclusive turns get a cooperative `CancellationToken`. After a grace period past the
    deadline (default 5 s) they are dropped and the activation is poisoned and reloaded,
    which is safe because of staged state (ADR 0006).
- **Delivery:** at-most-once by default, like Orleans. Opt-in idempotency keys and
  per-sender sequence numbers give dedup and FIFO (Restate's outbox approach) where needed.

### 4.6 Durable timers and reminders

- Reminders live with the shard: they are stored in grain storage, keyed by
  `hash(GrainId)` so a shard's reminders are one range scan (ADR 0007), and loaded by the
  owner on assignment. They fail over with ownership, with no separate
  scheduler to keep consistent (Restate's timer index; Dapr needed a whole Scheduler
  service).
- Timers are per activation, never overlap, and do not keep a grain alive unless they ask
  to (Orleans 8.2 semantics).

### 4.7 Wire, codegen, versioning

- **Interface macro** with explicit, stable ids. Names can change; ids cannot:

  ```rust
  #[raftor::grain_interface(id = 0x1001, version = 1)]
  trait Account {
      #[method(id = 1)]
      async fn deposit(&mut self, amount: u64) -> Result<u64, AccountError>;
      #[method(id = 2)]
      async fn balance(&self) -> u64;
  }
  ```

  It generates:
  - a request/response enum;
  - an `AccountRef` proxy whose methods return `impl Future + Send`, so no return-type
    notation is needed (RTN is still unstable in 2026);
  - a dispatch function keyed by `(interface id, method id)`, added to the node's dispatch
    table by explicit registration, `Node::builder().grain::<G>()` (ADR 0008);
  - a local fast path that moves arguments without serializing them.
- **Header:** a fixed binary layout carrying kind, correlation id, target grain, shard,
  epoch, interface id, method id, interface version, deadline, flags, call chain and trace.
- **Bodies and persisted state:** a field-tagged, skippable encoding (bilrost or musli wire
  mode, or a derive with `#[id(n)]` fields). It lets fields be added and removed, as in
  Orleans' Hagar serializer.
- **Fast path:** a positional codec (bitcode or postcard), negotiated per connection when
  schema hashes match.
- **Do not use bincode; its repository is archived.**
- **Rolling upgrades (after v1; ADR 0008 amendment):** members advertise supported interface
  versions in the Raft state machine, so routing and placement know which nodes can serve
  which versions. An incompatible activation is deactivated and re-placed, as in Orleans.

### 4.8 Grain state storage tiers

| Tier | What | When |
|---|---|---|
| Volatile | Memory only | Caches, sessions, presence |
| External | `GrainStorage` trait with CAS on `(epoch, version)`; providers for Postgres or FoundationDB, and fjall for single-node and dev | v1 default, Orleans-equivalent |
| Replicated shard | A Raft group per shard (openraft-multi), with the shard leader as host and the log as the source of truth; RocksDB/fjall is a rebuildable cache with snapshots to object storage | Later; Service Fabric / Restate class durability and fast failover with warm followers |

The `GrainStorage` interface is the same across tiers, so a grain type picks a tier by
configuration.

### 4.9 Placement and rebalancing

- **Shard rebalancing** is leader-driven: the Raft leader is the natural singleton.
  - Nodes gossip load (activations, CPU, memory) via chitchat or foca piggy-back.
  - The leader balances by entropy, weighted by node capacity, as Orleans' rebalancer does.
  - Moves are rate-limited, and messages are buffered during handoff (Akka).
- **Grain-level placement and co-location** come with phase 2 routing: resource-optimized
  placement, prefer-local, and later an ActOp-style repartitioner (sampled edges, top-K
  sketch, pairwise exchange).
- **Migration:** dehydrate the activation, transfer it, rehydrate it (Orleans 8.2
  `IGrainMigrationParticipant`). Grains can opt out with an `immovable` flag.

### 4.10 Runtime, transport, testing

- **Runtime:** tokio multi-thread in v1. The activation layer is organized per node-shard, so
  that thread-per-core later means "one `LocalRuntime` or compio executor per core owning a
  shard subset", without API changes. Keep grain futures `Send` in v1.
- **Transport:** one long-lived TCP connection per node pair (later per core), with
  pipelining, `LengthDelimitedCodec`, and rustls with the `ring` provider (ADR 0009
  amendment). Snapshots and state
  transfer go on separate connections to avoid head-of-line blocking. QUIC (quinn) remains an
  option. gRPC (tonic) is acceptable for admin only.
- **Deterministic simulation from day one:**
  - abstract clock, RNG, network and spawning behind a `Runtime` trait;
  - run whole clusters under turmoil (plus mad-turmoil) with seeds in CI, and openraft's
    `rt-sim` for the Raft group;
  - shuttle or loom for the mailbox and arena;
  - stateright for the handoff and fencing protocol;
  - proptest for codec round-trips and old-encoder → new-decoder compatibility;
  - Jepsen later.

### 4.11 Going further

- **WASM grains:** wasmtime 50 with the component model and WASI 0.3 for hot-swappable,
  sandboxed grain types. Too expensive per call for chatty grains; fine for coarse-grained or
  tenant code (the Golem model).
- **Hibernation** of connection-bound grains: sockets stay at the gateway while the grain is
  evicted (Durable Objects, Rivet).
- **SQL over cluster state:** expose activations, shards and metrics through DataFusion, as
  Restate does.
- **Durable execution mode:** journal a turn's external calls and replay them after failure
  (Restate, Temporal, Golem) as an opt-in grain kind built on the replicated-shard tier.
- **Transactions:** Orleans' design (early lock release, pipelined 2PC) is documented in
  PVLDB 2024. It is niche and heavy, and the last thing to build.

## 5. Decisions

All accepted on 2026-10-22; see [`docs/adr/`](../adr/).

| ADR | Decision |
|---|---|
| 0002 | Raft holds membership, the shard table and epochs; never per-grain entries |
| 0003 | Shards are hash ranges, splittable in place; the epoch is the Raft log index of the assignment |
| 0004 | Epoch-fenced writes, an output gate on by default, and a node lease for volatile grains |
| 0005 | `&mut self` / `&self` decide exclusive and shared turns; opt-in parallel shared turns; no reentrancy, cycles fail fast |
| 0006 | Staged state with commit points; poisoning; hybrid cancellation with a 5 s grace |
| 0007 | One conditional state record per grain; providers in-memory → fjall → Postgres → FoundationDB |
| 0008 | Explicit ids, bilrost field-tagged encoding, versioned interfaces, explicit registration |
| 0009 | TCP + rustls; `tls`/`mesh`/`insecure_dev` modes; cluster-id handshake |
| 0010 | In-memory control-plane state machine, Raft log in fjall, automatic voters, Discovery |
| 0011 | Tiered crates (platform/domain/features/app); feature contracts as domain traits |
| 0012 | Deterministic simulation and observability from the start |
| 0013 | Own activation layer on tokio; no actor framework dependency (2026-12-04) |
| 0014 | Shared-memory IPC (iceoryx2) deferred behind the transport interface (2026-12-04) |

Phase 1 also keeps the Shard Owner as host of every activation in its shard; the per-shard
directory comes in phase 2 (§4.3).

## 6. Open questions

1. **Output-gate latency** with Postgres: measure one commit per state-changing call before
   tuning defaults.
2. **Thread-per-core:** needs our own benchmark harness (ping-pong, fan-out, hot-spot).
3. **openraft 0.10 is alpha** (alpha.37): pin a tag and budget for API churn.
4. **Cost of poisoning** after force-cancelled exclusive turns, in practice.
