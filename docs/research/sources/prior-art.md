# Raftor prior-art report: virtual actor and durable-execution systems (as of 2026-10-22)

**How I checked things.** Where docs were thin I read primary sources: docs, vendor blogs and source code via `gh api`. Items marked **[unverified]** come from memory or secondary sources and I could not confirm them in a primary source. Dapr and Restate details come from their current `master`/`main` branches.

---

## 1. Dapr actors

**Model.** Dapr is Orleans-like: virtual actors are activated on first call and garbage-collected after an idle timeout. Each actor runs turn-based, holding a per-actor lock for a whole turn (methods, timers and reminders), and calls time out to break deadlocks ([concepts](https://docs.dapr.io/developing-applications/building-blocks/actors/actors-features-concepts/)).

**Placement (the important finding).**
- The classic Placement service uses `hashicorp/raft`, but only for leader election.
  - The raft FSM is a no-op, and the log, stable and snapshot stores are all in-memory: `fsm.New()` returns `noop`, `raft.NewInmemStore()`, `raft.NewInmemSnapshotStore()` ([leadership.go](https://github.com/dapr/dapr/blob/master/pkg/placement/internal/leadership/leadership.go), [fsm.go](https://github.com/dapr/dapr/blob/master/pkg/placement/internal/leadership/fsm/fsm.go)).
  - The placement table is soft state. The leader rebuilds it from the gRPC streams that sidecars hold open and report their hosted actor types on. Nothing about actor ownership is replicated or durable.
- Hashing is consistent hashing with virtual nodes (a `replicationFactor`) and "bounded loads" ([consistent_hash.go](https://github.com/dapr/dapr/blob/master/pkg/placement/hashing/consistent_hash.go)).
- Dissemination is a 3-phase LOCK → UPDATE → UNLOCK protocol per namespace, with a monotonically increasing table version ([placement disseminator](https://github.com/dapr/dapr/blob/master/pkg/placement/internal/loops/disseminator/disseminator.go)).
  - A coalesce window batches churn during rolling updates.
  - On timeout, only the streams that did not ack are evicted.
  - The default dissemination timeout is 8 s ([runtime config docs](https://docs.dapr.io/developing-applications/building-blocks/actors/actors-runtime-config/)).
- **New ("v2", on master; I could not confirm which release ships it).** Placement can now be served by the Scheduler service (`global.scheduler.placement.enabled=true`), and the standalone placement StatefulSet is not deployed ([chart NOTES.txt](https://github.com/dapr/dapr/blob/master/charts/dapr/templates/NOTES.txt)).
  - The placement leader is derived from go-etcd-cron's etcd-lease leadership table ([cron/leadership.go](https://github.com/dapr/dapr/blob/master/pkg/scheduler/server/internal/cron/leadership.go)).
  - The v2 protocol uses per-actor-type rendezvous hashing tables. Rounds are keyed by sequence number and scoped to the actor types whose ring changed, and tables are merged partially.
  - Rounds over disjoint type sets can run concurrently. Only requests for types whose table changed are blocked; others proceed ([daprd inflight.go](https://github.com/dapr/dapr/blob/master/pkg/actors/internal/placement/loops/disseminator/inflight/inflight.go), [rounds.go](https://github.com/dapr/dapr/blob/master/pkg/scheduler/server/internal/placement/loops/connections/rounds.go)).
  - Sidecar side: when the placement stream is lost, the sidecar halts actors it does not host. In-flight claims drain with a grace period.

**Reminders.**
- Since v1.15 (Feb 2025), reminders live in the Scheduler service by default (`SchedulerReminders=true`), with a one-time migration from state-store reminders ([v1.15 release](https://github.com/dapr/dapr/releases/tag/v1.15.0)).
- The Scheduler stores jobs in embedded etcd. Its replicas are peers; jobs are spread across them; undeliverable triggers are staged until a sidecar connects ([scheduler docs](https://docs.dapr.io/concepts/dapr-services/scheduler/)).
- v1.15 also rewrote the actor runtime with no API change, and fixed a "dissemination failure on stream hang".

**Reentrancy.** Opt-in. A `Dapr-Reentrancy-Id` header is propagated along the call chain, the lock is re-entered for a matching ID, and `maxStackDepth` defaults to 32 ([reentrancy](https://docs.dapr.io/developing-applications/building-blocks/actors/actor-reentrancy/)).

**State and consistency.**
- State goes to a pluggable state store (it must support transactions and ETags).
- There is no fencing between placement and storage. Single activation holds only as long as all sidecars agree on the table, which LOCK/UNLOCK tries to ensure. A partitioned sidecar with a stale table can double-activate until it times out.
- Performance numbers: none published officially.

**Steal:**
- Soft-state, push-disseminated routing tables with a version number and a LOCK/UPDATE/UNLOCK barrier.
- Scope barriers to the actor types (or shards) that changed, and coalesce churn.
- Reminders in a separate, durable, sharded scheduler instead of per-actor state.
- Header-based reentrancy with a depth cap.

**Avoid:** routing state that is not tied to a durable fencing epoch.

## 2. Cloudflare Durable Objects (DO)

**Model.** One globally unique object per ID/name. It is single-threaded, holds in-memory state plus private transactional storage, and is evicted when idle ([in-memory state](https://developers.cloudflare.com/durable-objects/reference/in-memory-state/)).

**Input and output gates** ([Easy, Fast, Correct](https://blog.cloudflare.com/durable-objects-easy-fast-correct-choose-three/)):
- **Input gate.** "While a storage operation is executing, no events shall be delivered to the object except for storage completion events." This removes interleaving at `await` points.
- **Output gate.** "New outgoing network messages will be held back until the write has completed." If the write fails, the messages are replaced with errors and the object restarts. As a result, `put()` need not be awaited.
- **Write coalescing.** Puts and deletes with no `await` between them commit atomically, so output-gate latency is "O(1) network round trips … not O(n)".
- **Cache and ordering.** A built-in cache of "several MB" serves reads; storage operations run in initiation order.
- **Opt-outs:** `allowConcurrency`, `allowUnconfirmed`, `noCache`.
- **Numbers:** a `get` takes "a couple ms" and a `put` "tens of ms" before caching.

**SQLite-backed storage** ([blog](https://blog.cloudflare.com/sqlite-in-durable-objects/)):
- SQLite runs in-process with a synchronous API. The Storage Relay Service captures the WAL through a VFS.
- Each commit is shipped to 5 followers in different data centers and confirmed at 3 acks.
- Batches go to object storage every 10 s or 16 MB, with a full snapshot once the logs exceed the DB size. Point-in-time recovery covers 30 days.
- Size limit: 10 GB per object at GA.

**Split-brain avoidance.** This is the key point. A replacement instance cannot start until the old one is dead or provably unable to confirm writes: SRS asks the followers, and if ≥3 of 5 agree to stop confirming the old instance's writes, the new one may start. This is quorum-based fencing at the storage layer, combined with output gates. Even if two instances briefly execute, the stale one can never release an externally visible effect, because its writes cannot be confirmed.

**Alarms.** One alarm per object, at-least-once delivery, retried with exponential backoff (2 s start, up to 6 retries), and `alarmInfo.retryCount` is exposed ([alarms](https://developers.cloudflare.com/durable-objects/api/alarms/)).

**WebSocket hibernation.** The object is evicted while client sockets stay open at the edge, and the constructor reruns on the next message. Per-socket attachments of 16 KB survive; ping/pong is auto-answered; no duration billing applies while hibernated ([docs](https://developers.cloudflare.com/durable-objects/best-practices/websockets/)).

**Location.**
- By default an object is created near its first `get()`. `locationHint` is best-effort and only used on that first `get`.
- `jurisdiction` (eu/us/fedramp) is a hard constraint.
- Objects do not migrate after creation ([data location](https://developers.cloudflare.com/durable-objects/reference/data-location/)).

**Steal:** input/output gates, implicit write coalescing, storage-quorum fencing of old instances, a single durable alarm per actor, and hibernation of connection-bound actors.

## 3. Restate (Rust, BSL license)

**Model.**
- Services, Virtual Objects and Workflows.
- A Virtual Object is keyed. Exclusive handlers allow "at most one handler with write access … per object key" (in effect a queue per key), and shared handlers are read-only and concurrent. Each object has K/V state ([services](https://docs.restate.dev/concepts/services)).
- Durable execution: every step's result is journaled, and on retry the journal is replayed.

**Architecture** ([architecture](https://docs.restate.dev/references/architecture)):
- **Bifrost** is a segmented virtual log based on Delos-style Virtual Consensus and LogDevice.
  - Each log has a single sequencer, and a write commits when a quorum of replicas acks.
  - Reconfiguration seals the active segment and publishes a new one through a compare-and-swap on the metadata store.
- **Metadata store** is built on Raft. The Cargo manifest shows a fork of TiKV `raft-rs` ([metadata-server Cargo.toml](https://github.com/restatedev/restate/blob/main/crates/metadata-server/Cargo.toml)). It holds membership, partition placement, epochs and segment descriptors, at low volume. The control plane needs only compare-and-swap ([first-principles blog](https://restate.dev/blog/building-a-modern-durable-execution-engine-from-first-principles)).
- **Partition processors.** There is one leader per partition, plus followers that keep warm state.
  - The leader tails the log and materializes everything into RocksDB: journals, idempotency records, object state, timers and inbox. RocksDB is derived and rebuildable from the log.
  - Snapshots go to S3, after which the log is trimmed.
- **Fencing.** A new leader obtains a new epoch and appends an epoch-bump record, so late appends from old leaders are fenced. Handler attempts also carry epochs, and events from superseded attempts are rejected.
- **Key → partition.**
  - A key is hashed to a `PartitionKey: u64`.
  - Partitions are equal-sized consecutive ranges of that space; the count is a `u16` ([sharding/lib.rs](https://github.com/restatedev/restate/blob/main/crates/sharding/src/lib.rs), [partitioner.rs](https://github.com/restatedev/restate/blob/main/crates/sharding/src/partitioner.rs)).
  - The invocation ID encodes its partition.
  - Everything for a key (state, journal, timers) lives in one partition, so the hot path has no cross-partition coordination.
  - **[unverified]** The default partition count, and whether it can be changed after provisioning.
- **Exactly-once.**
  - Cross-partition messages go through an outbox/"shuffler" and are deduplicated by sequence number.
  - Idempotency keys collapse duplicate calls.
  - A step durable at quorum is never re-executed.

**Performance** ([1.2 announcement](https://restate.dev/blog/announcing-restate-1.2); 3 nodes, 3× replication, c6id.8xlarge):

| Workload | Throughput | Latency |
|---|---|---|
| 9-step workflow | 8,571 workflows/s, ~94k steps/s | p50 116 ms, p99 163 ms |
| 1-step | 23,131 rps | p50 16 ms |
| Single step, low load | — | median 3 ms |

**Rust stack** ([Cargo.toml](https://github.com/restatedev/restate/blob/main/Cargo.toml)): tokio, tonic/prost, axum/hyper, rust-rocksdb, `bilrost` (protobuf-compatible encoding), flexbuffers, `object_store`, DataFusion and Arrow (SQL introspection over internal state), moka, dashmap, xxhash, jemalloc and metrics. It ships as a single binary with roles: log-server, worker, metadata-server, admin.

**Testing.** There is a public [restatedev/jepsen](https://github.com/restatedev/jepsen) repo. **[unverified]** I found no evidence of a deterministic-simulation harness such as madsim or turmoil.

**Steal:**
- Log-first partitions: the log is the source of truth, and the state store is a cache that can be rebuilt.
- Epochs on every append.
- The control plane only does compare-and-swap, so it is rarely on the data path.
- Inbox per key.
- Exclusive vs shared handlers.
- Snapshot to object store, then trim.
- DataFusion for introspection.

## 4. Akka Cluster Sharding, Persistence, SBR and Akka SDK

**Sharding** ([docs](https://doc.akka.io/libraries/akka-core/current/typed/cluster-sharding.html)):
- Entity ID → shard by hash modulo `number-of-shards` (default 1000). Shards are allocated to regions by a ShardCoordinator.
- Coordinator state is replicated with Distributed Data and not written to disk (the persistence mode is deprecated).
- **Allocation.** `LeastShardAllocationStrategy`, rate-limited by `rebalance-absolute-limit` and `rebalance-relative-limit` (default 0.1), with `rebalance-interval` 10 s. External allocation and consistent-hashing colocation are also available.
- **Handoff.** The region buffers messages while the shard stops its entities, with `handoff-timeout` defaulting to 60 s.
- **Remember entities.** Entities restart after a rebalance or crash. The store is ddata+LMDB or event-sourced, and enabling it disables passivation.
- **Passivation.** Idle (2 min), LRU, or an active-entity limit. The recommended default is segmented LRU with frequency-based admission and adaptive window (W-TinyLFU-like).
- **Shard lease (optional).** Each shard acquires the lease `<system>-shard-<type>-<id>` before creating entities and terminates if it loses it. The docs call it an extra safety net against partitions and against two clusters being formed by mistake.

**Split Brain Resolver** ([docs](https://doc.akka.io/libraries/akka-core/current/split-brain-resolver.html)):
- Strategies: keep-majority (default), static-quorum, keep-oldest, down-all, and lease-majority (an external arbiter, the Kubernetes lease).
- `stable-after` defaults to 20 s, and `down-removal-margin` defaults to the same.
- Default failover is about 45 s.
- The docs state that single instance is **not a hard guarantee**: GC pauses longer than `2 × stable-after` can produce duplicates.

**Persistence.**
- Built on the single-writer principle. Two writers interleave events with colliding sequence numbers.
- The fallback is a replay filter (`repair-by-discard-old`, `fail`, `warn`) ([docs](https://doc.akka.io/libraries/akka-core/current/typed/persistence.html)).
- In practice the journal's unique key `(persistenceId, seqNr)` acts as a weak optimistic-concurrency fence.

**Akka SDK 3.x.** A higher-level SDK with Event Sourced Entities, Key Value Entities, Workflows and Views. The runtime keeps one instance per entity and forwards commands to the host. Event Sourced Entities replicate across regions by default ([state model](https://doc.akka.io/concepts/state-model.html), [KVE](https://doc.akka.io/sdk/key-value-entities.html)). **[unverified]** Internals of the managed runtime.

**Steal:**
- A fixed shard count decoupled from node count.
- Rate-limited rebalancing.
- Buffering during handoff.
- Remember-entities as an opt-in per type.
- W-TinyLFU passivation.
- Per-shard lease as a second fence.

**Lesson:** a gossip cluster plus SBR is time-based, not safety-based.

## 5. Proto.Actor (Go/.NET)

**Cluster providers.** Membership comes from Kubernetes, Consul, seed nodes and others, feeding a MemberList and then a gossip layer. Gossip is delta-based key/value, used for topology consensus checks before rebalancing ([CLUSTER_MEMBERSHIP_GOSSIP.md](https://github.com/asynkron/protoactor-dotnet/blob/dev/CLUSTER_MEMBERSHIP_GOSSIP.md)).

**Identity lookup** ([overview](https://github.com/asynkron/protoactor-website/blob/master/hugo/content/docs/cluster/identity-lookup-net.md)):
- **PartitionIdentityLookup (default).**
  - Splits identity ownership (consistent or rendezvous hash) from activation placement (member strategy), so only actors on a leaving node move.
  - Lookup and activation take up to 2 hops.
  - Rebalancing starts after "all members reach topology consensus", via Pull/Push in Full/Delta handover modes with a handover chunk of 5000.
  - The docs admit "in rare cases … multiple activations … during topology changes and/or split brain" ([docs](https://github.com/asynkron/protoactor-website/blob/master/hugo/content/docs/cluster/partition-idenity-lookup.md)).
- **PartitionActivatorLookup (experimental).** The hash owner is also the host: one hop, but every reassigned actor moves on topology change ([docs](https://github.com/asynkron/protoactor-website/blob/master/hugo/content/docs/cluster/partition-activator-lookup.md)).
- **DB identity lookup (Redis/Mongo).** Uses the database's consistency and costs 2 DB calls per activation; concurrency is limited per node by a semaphore ([docs](https://github.com/asynkron/protoactor-website/blob/master/hugo/content/docs/cluster/db-identity-lookup.md)).
- **PID cache** on the client side in front of every lookup.

**Steal:**
- Separate "who owns the directory entry" from "where the activation runs".
- A barrier on topology consensus before handover.
- Chunked delta handover.
- A client-side PID cache with invalidation on topology change.

## 6. Service Fabric Reliable Actors

- **Partitioning.** An actor service is a partitioned *stateful* service, with uniform Int64 range partitioning over the full range. An ActorId hashes to Int64; an explicit Int64 ID maps directly to a partition ([platform](https://learn.microsoft.com/en-us/azure/service-fabric/service-fabric-reliable-actors-platform)).
- **Replica sets.** Each partition is a replica set with one primary and secondaries, and actors run only on the primary.
- **Durability levels.**
  - Persisted: disk plus 3 replicas.
  - Volatile: memory plus 3 replicas.
  - None: 1 replica.
- **Write path.** A write sends the whole named-state value to the secondaries, which write to disk. After quorum acks, the primary writes locally, so fine-grained state keys are recommended ([state mgmt](https://learn.microsoft.com/en-us/azure/service-fabric/service-fabric-reliable-actors-state-management)).
- **Failover.** The Failover Manager reconfigures replica sets, and failover is a reconfiguration ([reconfiguration](https://learn.microsoft.com/en-gb/azure/service-fabric/service-fabric-concepts-reconfiguration); [EuroSys'18 summary](https://blog.acolyer.org/2018/06/05/servicefabric-a-distributed-platform-for-building-microservices-in-the-cloud/)). **[unverified]** The epoch details: the replicator fences old primaries using configuration epochs.
- **Concurrency.** Turn-based. Reentrancy is on by default via logical call context; timers and reminders start a new context. Delivery is best-effort and duplicates are possible ([intro](https://learn.microsoft.com/en-us/azure/service-fabric/service-fabric-reliable-actors-introduction)).

**Relevance:** this is the closest existing model to "Raft group per partition". Single activation follows from single primary per replica set, and state replication is quorum-based within the partition.

**Cost:** many replica groups, and reconfiguration machinery.

## 7. Temporal (only the actor-relevant ideas)

- **Workflow as actor.** A workflow is effectively a durable, single-threaded actor whose state is reconstructed by deterministic replay of its event history.
- **Two-level sharding.** workflowId → a fixed number of history shards, then shard → host through Ringpop consistent hashing.
- **Fencing.** Each shard's `RangeID` is a monotonically increasing fencing token checked in every database transaction, so a host that has lost ownership fails its conditional write ([community explanation](https://community.temporal.io/t/how-history-service-moudle-process-the-field-range-id/3386), [Understanding internals](https://community.temporal.io/t/understanding-temporal-internals/569)). Rapidly rising RangeIDs signal an unstable membership ring.
- **Sticky execution.** A cached in-memory workflow on a worker avoids full replay ([docs](https://docs.temporal.io/sticky-execution)). **[unverified]** Current docs URL.

**Steal:**
- Gossip or hash-ring placement is acceptable *only* when paired with a storage-level fencing token.
- Deterministic replay as an opt-in "durable actor" mode.

## 8. Ray actors

- **Ownership model.** The worker that created an actor owns it, and non-detached actors fate-share with their owner. Detached actors are owned by the GCS.
- **Restarts.** `max_restarts` reruns the constructor, with no state restoration. `max_task_retries` switches between at-most-once (default) and at-least-once delivery, preserving order ([actor FT](https://docs.ray.io/en/latest/ray-core/fault_tolerance/actors.html)).
- **GCS.** The Global Control Service is the actor directory. It is in-memory by default (a single point of failure) or backed by Redis. While the GCS is down, existing actors keep running but none can be created or restarted ([GCS FT](https://docs.ray.io/en/latest/ray-core/fault_tolerance/gcs.html)).

**Steal:** an explicit choice of delivery semantics per actor type. Ownership-based fate sharing is useful for ephemeral child actors.

## 9. Rust-native and WASM systems

| System | What it is | Maturity |
|---|---|---|
| **Golem** ([repo](https://github.com/golemcloud/golem), ~1.5k★, Golem Source License, not OSI) | WASM components (wasmtime) as durable "agents" (formerly workers). Each has an oplog (event-sourced journal of host calls) and is replayed on another executor after failure. A shard manager assigns shards to executors. HA has been added: leader election via etcd ([leader_gate.rs](https://github.com/golemcloud/golem/blob/main/golem-shard-manager/src/leader_gate.rs)) and executor-keyed `ShardLeaseState`. Earlier the shard manager was a single point of failure ([1.0 post](https://golem.cloud/blog/golem-1-0-is-live-a-heartfelt-letter-from-the-golem-team/)). Oplogs are in Redis, metadata in Postgres/SQLite (DeepWiki, secondary). | Active, 1.x |
| **Rivet** ([repo](https://github.com/rivet-dev/rivet), Apache-2.0, ~6.3k★) | Actors keyed by name, each with K/V or SQLite state, queue, WebSockets, scheduling and hibernation; a Cloudflare-DO-like model you can self-host. Rust single binary with a Postgres, filesystem or FoundationDB backend. Vendor claims: 12.3 ms p50 wake from hibernation, about 72 KB per actor ([rivet.dev](https://rivet.dev/)). | Active; FDB backend partly experimental |
| **Obelisk** ([repo](https://github.com/obeli-sk/obelisk), AGPL) | Deterministic WASM workflow engine, SQLite-backed, single node. | Active, small |
| **Lunatic** ([repo](https://github.com/lunatic-solutions/lunatic)) | Erlang-style WASM runtime. | Stale; last push March 2025 |
| **Spin** | Serverless WASM. Not actors. | Active |
| **Kameo** (~1.4k★, libp2p remote) | Local and remote actor library. Not a virtual-actor platform. | Active |
| **Ractor** (~2.1k★, `ractor_cluster`) | Local and remote actor library. Not a virtual-actor platform. | Active |

Takeaway: no Rust-native Orleans-class system with Raft-backed placement exists. Restate is the closest in rigor, but it is a durable-execution engine rather than an in-memory actor runtime.

## 10. Erlang/OTP and Elixir

- **`pg` (OTP 23+).** Process groups with strong eventual consistency. Scopes form independent overlays, and membership is not transitive across non-meshed nodes ([pg](https://www.erlang.org/doc/apps/kernel/pg.html)).
  - `global` takes cluster-wide locks for name registration and is known to scale poorly. **[unverified]** I have no fresh primary source for this.
- **Horde.** A delta-CRDT registry and supervisor. It is AP: duplicates can occur, and when the registry detects one it kills it with a distinctive exit reason. A hash ring limits races to periods of membership change. `UniformQuorumDistribution` shuts down when fewer than half the nodes are reachable ([Horde](https://horde.hexdocs.pm/readme.html)).
- **Swarm.** Older; in practice superseded by Horde. **[unverified]** Its current status.
- **Partisan.** Pluggable overlays (full mesh, HyParView, client-server), parallel channels to avoid head-of-line blocking, and fault injection ([USENIX ATC'19](https://www.usenix.org/conference/atc19/presentation/meiklejohn)).

**BEAM lessons that carry over to virtual actors:**
- **Let it crash.** On panic, drop the in-memory activation, keep the durable state, and reactivate lazily. The virtual-actor lifecycle *is* the supervisor.
- **Links and monitors.** Expose "watch actor X" as a cluster-level monitor event tied to deactivation or ownership change, and send `DOWN`-style notifications on node loss.
- **Bounded restart intensity.** Use max restarts per window per actor type and quarantine poison actors (Golem now does this per-agent for unreadable oplogs).
- **Selective receive.** Mostly an anti-pattern for throughput because of O(n) mailbox scans. The useful part is priority or system lanes, for example control messages bypassing the user queue, and Restate's exclusive/shared split.
- **No shared state.** Message-only isolation maps cleanly onto Rust ownership: `Send` messages and no `Arc<Mutex>` inside actors.

## 11. Deterministic simulation testing (DST)

- **FoundationDB.** The Flow actor language compiles async actors to callbacks. The whole cluster runs single-threaded in simulation with a seeded RNG, simulated network, disk and clock, and BUGGIFY fault injection. Per FDB's authors, it was built only in simulation for its first 18 months ([SIGMOD'21 paper](https://dl.acm.org/doi/10.1145/3448016.3457559), [Strange Loop 2014](https://thestrangeloop.com/2014/testing-distributed-systems-w-slash-deterministic-simulation.html)).
- **TigerBeetle VOPR.** Stubs clock, network and disk. A seed plus a commit hash gives exact replay. It drops and reorders packets, partitions the network and corrupts storage, with assertions kept on in production ([vopr.md](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/internals/vopr.md)).
- **Restate.** Jepsen black-box tests ([repo](https://github.com/restatedev/jepsen)). I found no DST.
- **Rust options:**
  - [`madsim`](https://github.com/madsim-rs/madsim) (RisingWave), which replaces tokio and std time, random and net.
  - [`turmoil`](https://github.com/tokio-rs/turmoil) (tokio-rs), a simulated network and hosts.
  - openraft is designed so storage and network are traits, which makes both easy to stub.

**For Raftor:** abstract `Clock`, `Rng`, `Network` and `Storage` from day one, behind a `Runtime` trait, so the cluster (openraft plus actor hosts) runs in one deterministic executor.

---

## Top 15 ideas Raftor should steal (ranked)

1. **Shard-level epoch fencing on every write and append** (Restate epochs, Temporal RangeID). This is the only thing that makes single activation *safe*, not merely likely.
2. **Raft holds the shard→node assignment plus epoch, never per-actor locations** (Restate metadata store, Akka's fixed shard count). It keeps the Raft log small and the hash lookup local.
3. **A fixed number of virtual shards (e.g. 2^10–2^16) over hashed keys, with range partitions** (Restate u16 ranges, Akka 1000, Service Fabric Int64 ranges). Rebalancing moves shards, not actors.
4. **Output gates: hold an actor's replies and outgoing messages until its state write is durable** (Cloudflare DO). Correct code by default, and a stale owner cannot leak effects.
5. **Implicit write coalescing per turn** (Cloudflare DO). One durable round trip per turn regardless of the number of puts.
6. **Log-first shard state: the replicated log is the source of truth, and RocksDB plus snapshots in an object store are a rebuildable cache** (Restate). Fast failover, cheap trimming, warm followers.
7. **A per-key inbox with exclusive vs shared (read-only) handlers** (Restate). Turn-based safety plus concurrent reads.
8. **Versioned, scoped routing-table dissemination with a LOCK/UPDATE/UNLOCK barrier that only blocks shards or types that changed** (Dapr v2). Topology churn without a global pause.
9. **Durable reminders and timers stored in the shard that owns the actor** (Restate timer index; Dapr moved reminders to a scheduler). Reminders fail over with ownership, so there is no separate scheduler to keep consistent.
10. **Header- or context-based reentrancy with a call-chain ID and a depth cap** (Dapr, Service Fabric). Prevents A→B→A deadlocks without unbounded interleaving.
11. **Rate-limited rebalancing with buffered handoff and a graceful stop message** (Akka). Avoids thundering moves and lost messages during deploys.
12. **W-TinyLFU or LRU passivation with an active-entity cap per node** (Akka). Bounded memory under hot or cold skew.
13. **Hibernation for connection-bound actors: keep sockets at the gateway and evict the actor** (Cloudflare DO, Rivet). Massive fan-in at low memory.
14. **Idempotency keys plus dedup by sequence number on cross-shard messages via an outbox** (Restate). Exactly-once actor-to-actor delivery across shards.
15. **Deterministic simulation testing from day one** (FoundationDB, TigerBeetle; madsim or turmoil). The only realistic way to validate items 1, 4 and 8 under partitions.

**Honourable mentions:**
- Client-side PID or route cache invalidated by table version (Proto.Actor).
- Exposing internal state over SQL with DataFusion (Restate).
- Per-actor quarantine on poison state (Golem).
- Monitors and links as cluster events (BEAM).

## Single-activation strategies compared

| Strategy | Mechanism | Safe under partition? | Cost |
|---|---|---|---|
| **Gossip or hash ring only** (Orleans pre-9 default, Proto.Actor partition lookup, Horde, classic Dapr) | Everyone computes the owner from the membership view | **No.** Divergent views produce duplicates; docs admit it | Cheapest; no extra I/O |
| **Gossip plus SBR, timeouts and margins** (Akka) | Down the minority, wait `down-removal-margin` before restarting | **Probabilistic.** Breaks with GC pauses or clock and timing assumptions (docs say so) | ~25–45 s failover |
| **Leases** (Akka shard lease, Kubernetes lease, Golem shard leases, etcd) | Owner holds a TTL lease and stops when it expires | **Only with bounded clock drift and bounded pauses.** A paused holder can act after expiry unless combined with fencing (Kleppmann's argument) | Lease renewals; failover ≥ TTL |
| **Raft-assigned shard ownership** (Raftor's baseline, Restate's metadata store) | Linearizable assignment of shard→node in the Raft log | Assignment is safe, but a deposed node that has not yet *learned* it was deposed can still serve. Needs one of the two rows below | Raft writes only on rebalance; cheap |
| **Epoch / fencing token checked at the storage or log layer** (Restate epochs, Temporal RangeID, Cloudflare SRS 3-of-5 refusal, Kafka-style producer epochs) | Every write carries the shard epoch; storage rejects stale epochs, and a new owner bumps the epoch before serving | **Yes, for state.** A stale owner may compute, but cannot commit, and with output gates cannot emit | One compare per write; the storage must be shared or replicated (not node-local), or the epoch must be in the replicated log |
| **Raft (or replica-set) group per shard** (Service Fabric, CockroachDB- or TiKV-style) | The shard's leader *is* the activation host; state is replicated in the group | **Yes.** Leader lease and quorum writes; an old leader cannot commit without quorum | Heaviest: N groups × replication, heartbeats and log I/O for every write. Best durability and fastest failover with warm followers |

**Recommendation for Raftor:**
- Use openraft (a single metadata group) for membership and shard→node assignment, carrying a per-shard epoch.
- Make every state write and log append conditional on that epoch, and hold outgoing effects behind an output gate until the conditional write commits.
- Add a short leader lease only to let the owner serve reads locally.
- Treat Raft-per-shard (multi-Raft) as an opt-in durability tier for hot or critical actor types, not the default.

This gives real partition safety for state and externally visible effects. What you give up: a deposed owner can waste work until it learns of the new epoch, and actor-local side effects that bypass the gate, such as raw HTTP calls, are not protected (the same caveat Cloudflare and Restate document).

**Could not verify:**
- Exact Dapr release containing scheduler-served placement (it is on master and in the Helm chart).
- Restate's default partition count and whether repartitioning is possible.
- Service Fabric's replicator epoch internals.
- Akka SDK runtime internals.
- Golem's current oplog backend (secondary source only).
- Rivet performance numbers (vendor-only).
- Any Restate DST harness.
