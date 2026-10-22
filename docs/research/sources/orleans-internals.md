# Microsoft Orleans, mechanism by mechanism (research report for Raftor, as of 2026-10-22)

## 0. Version timeline (verified on NuGet and GitHub)

- **7.0.0**: 2022-11-08. **8.0.0**: 2024-01-05. **8.2.0**: 2024-07-12. **9.0.0**: 2024-11-14. **9.1.0**: Feb 2025. **9.2.0**: 2025-07-14. **10.0.0**: 2026-01-20.
- **Latest is 10.4.0**, published 2026-10-03. Source: NuGet registration API for `microsoft.orleans.runtime`; https://github.com/dotnet/orleans/releases
- The 10.x line (10.1 to 10.4) has concentrated on:
  - the distributed directory's rolling-upgrade handoffs and duplicate-activation recovery;
  - membership fencing and adaptive probe timeouts;
  - trailing `CancellationToken` across runtime, reminder, streaming and transaction APIs;
  - two preview subsystems, **Orleans.Journaling** (durable state machines; JSON Lines; Azure Table, Redis and S3 Express backends) and **Durable Jobs** (scheduled one-shot jobs).
- Journaling and Durable Jobs still ship as `-alpha` packages (https://www.nuget.org/packages/Microsoft.Orleans.Journaling/10.3.0-alpha.1, https://github.com/dotnet/orleans/pull/11319).

---

## 1. The virtual actor model

**Identity**
- Since 7.0, `GrainId` is `type/key`, and both parts are strings: a `GrainType` plus an opaque key span.
- The old compound id (numeric type code, category, 3 bytes of generic info) was removed because it could not represent generic grains cleanly.
- Key kinds still appear as interface markers (`IGrainWithGuidKey`, `IGrainWithIntegerKey`, `IGrainWithStringKey`, and the Guid+string and long+string compound kinds). On the wire they are all strings.
- Attributes decouple the persisted name from the CLR name:
  - `[GrainType("...")]` on the class sets the type part.
  - `[DefaultGrainType]` on an interface picks the default implementation.
  - `[GrainInterfaceType]` on an interface lets you rename it without breaking stored references.
- Stream ids also became strings (namespace + key).
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/migration-guide, https://devblogs.microsoft.com/dotnet/whats-new-in-orleans-7/

**"Always exists"**
- A grain reference is a pure function of the id. The first message to it triggers placement, a directory registration and an activation.
- The idle activation collector later removes it. Callers never create or destroy grains.
- The docs call this "at most one activation of a grain exists at any point in time" (https://learn.microsoft.com/en-us/dotnet/orleans/host/grain-directory). That is true only in steady state; see section 2.

**Lifecycle**
- Grains use an observable lifecycle with stages `First=int.MinValue`, `SetupState=1000` (persistent state loaded here), `Activate=2000` (`OnActivateAsync` / `OnDeactivateAsync` run here) and `Last=int.MaxValue`.
- Components injected into a grain can subscribe to stages without any grain code.
- Since 7.0, `OnDeactivateAsync(DeactivationReason, CancellationToken)` carries a reason.
- The docs say: "grains aren't always deactivated during some error cases (such as silo crashes)… applications shouldn't rely on the grain lifecycle always executing." Do not persist critical state in OnDeactivate.
- Since 7.0 grains can be POCOs via `IGrainBase`.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-lifecycle

**Live migration (8.2+)**
- `MigrateOnIdle()` dehydrates the activation, transfers it and rehydrates it before `OnActivateAsync`, through `IGrainMigrationParticipant`.
- `IPersistentState` / `Grain<T>` migrate automatically.
- `[Immovable(ImmovableKind.Repartitioner | Rebalancer | Any)]` opts out of automatic moves.
- Stateless workers, system targets, grain services and client grains cannot migrate.
- Source: same lifecycle page.

**Idle collection**
- Default `CollectionAge` is 15 minutes (it was 2 hours in 3.x). `CollectionQuantum` is 1 minute.
- These count as activity: a received call, a reminder, a stream event.
- These do not count: outgoing calls, and timers (unless the timer sets `KeepAlive=true`, 8.2+).
- Controls are `DelayDeactivation` (not a pin), `DeactivateOnIdle`, `[KeepAlive]`, and per-class ages.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/host/configuration-guide/activation-collection

**Memory-based activation shedding (9.2, PR #9532)**
- Opt-in: `EnableActivationSheddingOnMemoryPressure=false` by default.
- Memory is polled every 5 s. Above `MemoryUsageLimitPercentage=80` the collector deactivates, LRU/oldest first, until usage is under `MemoryUsageTargetPercentage=75`.
- `[KeepAlive]` and `DelayDeactivation` are respected "though they may be deactivated if memory pressure is severe enough."
- 10.2 made the collector "safer under memory pressure."
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-lifecycle, https://github.com/dotnet/orleans/releases/tag/v9.2.0
- Minor doc inconsistency: one page says "idle" activations are deactivated, another says "older and less-recently-used."

---

## 2. Grain directory

**What it is**
- A map from GrainId to activation address (silo + activation id).
- Each silo keeps a local lookup cache. Stale entries are corrected lazily through `CacheInvalidationHeader` entries piggy-backed on messages (up to 16 per message).
- "Adaptive directory caching" was removed in 9.2 (#9542).
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/implementation/grain-directory, plus the `Message.cs` source.

**The original eventually-consistent DHT (`LocalGrainDirectory`), still the default in 10.x**
- Silos are hashed onto a ring, and each silo owns the directory partition for its arc.
- The 2014 paper states the trade-off explicitly: "In failure-free times, Orleans guarantees that an actor only has a single activation. However, when failures occur, this is only guaranteed eventually… two activations of the same actor are registered in two different directory partitions… once the membership has settled, one of the activations is dropped… We made this tradeoff in favor of availability over consistency." Source: https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/Orleans-MSR-TR-2014-41.pdf
- Current docs still describe the default as "Eventually consistent… Allows occasional duplicate activations during cluster instability."
- Practitioners raise a real issue here: a losing duplicate may have written state. Only storage ETags save you. See https://github.com/dotnet/orleans/issues/8242

**Strongly-consistent distributed directory (`DistributedGrainDirectory`)**
- History: PR #9103 shipped it in 9.0. It was hardened by #9958 (failure safety, "lease holds") and #10323 (rolling-upgrade handoffs), plus 10.2–10.4 fixes.
- It is **opt-in** via `AddDistributedGrainDirectory()` and marked experimental (`ORLEANSEXP003`). It can be the default or a named directory used per grain type.
- Issue #2428 ("stronger single-activation guarantee", open since 2016) was closed on **2026-10-11** as "Implemented by the strongly-consistent in-cluster grain directory." Source: https://github.com/dotnet/orleans/issues/2428
- Doc conflict: the implementation doc says it "superseded" the old one in 9.0, while the user docs say "available starting with Orleans 10.0… preview" and that the default is still eventually consistent. **The opt-in reading is better supported.**

How it works (https://learn.microsoft.com/en-us/dotnet/orleans/implementation/grain-directory):
- **Design basis.** It follows the two-phase Virtual Synchrony methodology, "with similarities to Vertical Paxos." It depends on membership producing totally ordered, monotonically versioned *views*.
- **Partitioning.** Consistent-hash ring with **30 virtual nodes (ranges) per silo**, Dynamo/Cassandra style.
- **Normal phase.** Each partition owner serves requests locally with no coordination. Every request carries the caller's view number and every response carries the partition's. A mismatch triggers synchronization and a retry.
- **View change.** It uses versioned **range locks** (the "wedges" of virtual synchrony):
  1. The old owner seals the range and snapshots it.
  2. The new owner pulls and applies the snapshot.
  3. The new owner starts serving.
  4. The old owner deletes the snapshot.
  A range can split across several new owners.
- **Crash recovery.** The new owner queries **all active silos** for their activations of the affected ranges and rebuilds the range. Recovery is also used when a silo skipped intermediate views.
- **Lease holds (late 2026).** After ungraceful failure or a failed snapshot transfer, the system applies grain/range "safety lease holds." Registration waits for the hold to expire before allowing a replacement activation. This closes the window in which a silo declared dead hasn't yet noticed. Lease policy is set in `GrainDirectoryOptions`.
- **Still open.** I could not find a statement on how clock skew, GC pauses or VM freezes interact with these leases. Reuben Bond raised exactly those concerns in 2022, and I found nothing saying they are resolved.

**Pluggable directories**
- Redis and Azure Table (since 3.2), ADO.NET (9.2; SQL Server, PostgreSQL, MySQL, Oracle), selected per grain class with `[GrainDirectory(GrainDirectoryName="...")]`.
- The docs recommend them for a "stronger single-activation guarantee," for registrations that survive full restarts, and for fewer deactivations on silo shutdown.
- Known bug: 10.2.0 regressed so that a *named* distributed directory caused duplicate activations for grains on the default directory (#11512, fixed).

**Takeaway for Raftor.** Orleans spent about 10 years on the eventually-consistent directory and is only now converging on view-synchronous ownership plus leases. Raft gives you that view sequence for free. Directory-range ownership is a natural thing to derive from the Raft log, without replicating every registration through it.

---

## 3. Cluster membership

Source for this section: https://learn.microsoft.com/en-us/dotnet/orleans/implementation/cluster-management

**Mechanism**
- **Table.** A durable `IMembershipTable` (Azure Table, ADO.NET, Cosmos, DynamoDB, Cassandra, ZooKeeper, Consul, Redis, in-memory for dev). Each row is keyed by `ip:port:epoch`. The epoch is the start time, so a restarted process is a new silo.
- **Probing.** Silos probe each other directly over the data TCP connections. Monitors are chosen as successors on a consistent-hash ring of silo ids.
- **Suspicion and death.**
  - After `NumMissedProbesLimit=3` missed probes (period 10 s), a silo writes a timestamped suspicion into the target's row.
  - With `NumVotesForDeathDeclaration=2` fresh suspicions inside `DeathVoteExpirationTimeout=180s`, the last suspecter writes `Dead`.
  - All writes are read-modify-write with ETag/version CAS.
- **Ordered views.** Every write also bumps a single **membership-version row** atomically. That gives a **total order of membership views**, which the strongly-consistent directory relies on.
- **Propagation.** After any write the writer broadcasts a table snapshot. Periodic full-table reads are the fallback.
- **Joining.** A joining silo must verify two-way connectivity to every active silo.
- **Self-fencing.** "Enforcing perfect failure detection": once marked Dead, everyone stops talking to the silo, and when it reads its own status it **kills itself**. An external supervisor (Kubernetes etc.) must restart it with a new epoch.
- **Lifeguard-inspired additions.**
  - `LocalSiloHealthMonitor` scores the local silo 0–8 on thread-pool latency, timer drift, probe success and similar signals. Unhealthy silos lengthen their own probe timeouts so they get voted out before they vote out healthy peers.
  - **Indirect probing** goes through a random intermediary. A NACK from a healthy intermediary counts as both votes.
- **IAmAlive.** The timestamp is written every 30 s. Since 9.x it is used for disaster recovery: silos stale for `NumMissedTableIAmAliveLimit=3` periods are ignored by joiners, so a cold restart can evict corpses. Older docs said it was diagnostics-only.

**Changes in 9.1** (https://github.com/dotnet/orleans/releases/tag/v9.1.0)
- Each silo now monitors **10 silos** instead of 3.
- Stale-silo detection dropped from **10 minutes to 90 seconds** (#9305).
- An **expander graph** speeds up eviction when many silos fail at once (#9301).
- Stale silos are ignored in vote counts.

**Later changes**
- 10.3 added connection-liveness checks and adaptive probe timeouts.
- 10.4 added "stronger membership consistency across providers."
- Typical detection is about 15 s with defaults.

**Guarantees and limits**
- Accuracy is preferred over completeness. A table outage never wrongly kills a silo, but no joins or death declarations happen during it.
- Any number of failures is tolerated (f ≤ n). No quorum is required, which the docs contrast with Paxos.
- **Scalability.** All writes serialize through the version row: "proven effective in production with up to 200 silos but might face challenges beyond a thousand."

**Compared with SWIM**
- Shared: direct and indirect probing, plus Lifeguard local-health awareness.
- Different:
  - No gossip dissemination. Agreement is outsourced to the table's CAS, so views are linearizable and totally ordered rather than eventually converged.
  - A small fixed monitor set rather than random probe targets.
  - Self-termination on being declared dead.

**Weaknesses**
- The external store is a hard dependency for membership changes.
- The version-row contention ceiling.
- Silos can miss intermediate views. The docs list this as the reason directory recovery is needed, and suggest "a future improvement… ensuring all silos see all views." Raft log replay gives you exactly that.

**Raft mapping.** Raft can replace the table and its CAS directly. Keep Orleans' **peer-to-peer probing plus vote-to-evict plus self-fencing** as the failure detector that *proposes* membership changes to the Raft log.

---

## 4. Placement and rebalancing

Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-placement

**Placement happens only on first activation.** The directory then pins the location, which is why hash placement tolerates membership churn. Built-in strategies:

| Strategy | Behavior |
|---|---|
| Random | The default until 9.2. |
| PreferLocal | Local silo if it is compatible, else random. |
| HashBased | `hash(grainId) mod` the compatible silos ordered by address. Not stable across membership changes. |
| ActivationCountBased | Power-of-two-choices over published activation counts, with local prediction of recent placements. Default k=2. |
| ResourceOptimized | Added in 8.1/8.2 and the **default since 9.2** (#9533). Weighted, normalized score: CPU 40, memory usage 20, available memory 20, max available memory 5, activation count 15. Signals are smoothed by a "cooperative dual-mode Kalman filter." `LocalSiloPreferenceMargin=5` favors the local silo when it is close to the best. |
| SiloRoleBased | Deterministic placement onto silos with a given role. |
| StatelessWorker | Local and multi-activation, not in the directory. |
| Custom | `IPlacementDirector.OnAddActivation(strategy, target, context)` returns a `SiloAddress`. |

- **Since 9.x** there are also **placement filters** (zone-aware, tiered, hardware affinity) based on silo metadata, and **placement hints** via `RequestContext`.
- **Versioned grains** are placed only on silos that have a compatible interface version.

**Activation repartitioner**
- History: experimental in 8.2 (`ORLEANSEXP001`), opt-in with `AddActivationRepartitioner()`. Written by Ledjon Behluli and based on MSR's **ActOp** (EuroSys 2016). Sources: https://github.com/dotnet/orleans/releases/tag/v8.2.0, https://www.microsoft.com/en-us/research/wp-content/uploads/2016/06/eurosys16loca_camera_ready-1.pdf
- **Edge sampling.** Each silo samples grain-to-grain message edges into a lossy MPSC ring buffer drained by one thread.
- **Heavy-edge tracking.** It keeps only the **top-K heaviest edges** using a **Filtered Space-Saving** sketch (a max-heap plus a sketch for the tail). Defaults: `MaxEdgeCount=10_000`, `MaxUnprocessedEdges=100_000`.
- **Anchoring filter.** A **blocked Bloom filter** marks grains that are already well placed and drops them from top-K, which lets K be about 10x smaller. Error rate defaults to 0.01. It can saturate and has no decay.
- **Pairwise exchange.** Every 1–2 minutes (randomized) two silos exchange candidate sets. Each computes the grains it wants to send, and a greedy pass picks the final set that minimizes cross-silo edge cost **while keeping both silos' activation counts balanced** within a tolerance. The silo then sits out a `RecoveryPeriod` of 1 minute.
- **Reported gains:** 30–110% throughput in initial benchmarks.
- **Caveats:** bad for random communication, small clusters, or short-lived grains.

**Activation rebalancer**
- History: PR #9140 landed in 9.0, but the docs list it as 10.0+. Experimental, `ORLEANSEXP002`, opt-in via `AddActivationRebalancer()`.
- It runs as a **cluster singleton grain**. Silos publish memory and activation counts to it.
- **Balance metric.** It computes Shannon entropy of the activation distribution, weighted by memory relative to the **harmonic mean** of silo memory. The harmonic mean keeps an outlier silo from being starved.
- **Session loop.** While entropy is below the maximum by more than `AllowedEntropyDeviation`:
  1. Pair the most-apart heavy and light silos.
  2. Migrate a delta scaled by a cycle-growth and silo-count factor every 15 s.
  3. Stop after `MaxStagnantCycles=3` cycles without gain.
- The repartitioner widens its imbalance tolerance based on the rebalancer's reports, so the two can coexist.
- Sources: https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-placement, https://www.ledjonbehluli.com/posts/orleans_adaptive_rebalancing/

**Takeaway.** Placement is cheap and local, and the directory makes it sticky. All global optimization is an *after-the-fact migration* layer. That is a clean split to copy.

---

## 5. Concurrency

Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/request-scheduling

**Turn-based execution**
- Each activation executes one *turn* (a synchronous slice between awaits) at a time. It is never parallel.
- By default it is **non-reentrant at request granularity**: a request runs to completion, including across awaits, before the next request starts.

**Deadlocks**
- Call cycles (A→B→A, or mutual A↔B) **deadlock until the call times out**. The default `ResponseTimeout` is 30 s from my recollection; the doc text only says "after a while." The timeout then surfaces as an exception.
- There is no deadlock detection for ordinary calls. Transactions use timeouts and reconnaissance ordering instead (section 10).
- Open issue: "Awaiting this.AsReference call causes deadlock in Orleans 7+" (https://github.com/dotnet/orleans/issues/8984).

**Interleaving controls**

| Control | Effect |
|---|---|
| `[Reentrant]` (class) | Any requests may interleave. |
| `[AlwaysInterleave]` (interface method) | Interleaves with everything. |
| `[ReadOnly]` (method) | Interleaves only with other ReadOnly calls. |
| `[MayInterleave(nameof(staticPredicate))]` | Per-message predicate over the `IInvokable`. |
| **Call-chain reentrancy** (7.0+) | `using var _ = RequestContext.AllowCallChainReentrancy()` lets downstream calls in *this* chain re-enter this grain. It is per grain and per call chain. `SuppressCallChainReentrancy()` is for library authors. |

- The older global call-chain reentrancy was buggy in 2.x and removed. It was reintroduced in this scoped form in 7.0.
- `[Unordered]` is obsolete in 10.0. The migration guide says "Message ordering was never guaranteed regardless of this attribute." **Orleans has no FIFO guarantee between a sender and receiver.**

**Timers**
- `RegisterGrainTimer` (8.2+) callbacks **do not interleave by default**; the old `RegisterTimer` did.
- They accept a CancellationToken, go through call filters, and `KeepAlive` is optional.

**Stateless workers**
- `[StatelessWorker(maxLocalWorkers)]`, defaulting to the CPU core count.
- Always executes locally (no serialization or network). Not registered in the directory. Not individually addressable.
- The pool grows when all activations are busy and shrinks through idle collection.
- 9.2 made the scaling "fully adaptive" (#9378).
- Not versioned. Not reentrant unless marked.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/stateless-worker-grains

**`[OneWay]`**
- Fire-and-forget: no response message, and the caller returns immediately.
- Recommended for observers. https://learn.microsoft.com/en-us/dotnet/orleans/grains/oneway

**Cancellation**
- **Native `CancellationToken` (9.x, #9127).** One trailing token per method; a second one is analyzer error `ORLEANS0109`. It is checked before send, cancels the request while it is still queued, and while the call is in flight it is propagated cross-silo as a cancel message, which can be batched.
- **Cooperative only.** The runtime never aborts running code.
- **Compatible.** Adding or removing the token parameter does not break callers.
- **Timeout cancellation.** `CancelRequestOnTimeout` sends a cancel when a call times out.
  - **Conflict:** the 10.0 migration guide says the default changed from true to **false**, while the cancellation page still says the default is true. Treat it as **false in 10.x**.
- `WaitForCancellationAcknowledgement` is false by default.
- The legacy `GrainCancellationToken` is now legacy.
- 10.4 extended trailing tokens across runtime, reminder, stream and transaction APIs.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/cancellation-tokens

---

## 6. Messaging and runtime

**Message header** (from `src/Orleans.Core/Messaging/Message.cs` on main)
- Identity and routing: `CorrelationId`; packed headers holding Direction {Request, Response, OneWay}, ResponseType {Success, Error, Rejection, Status} and an 8-bit `ForwardCount`; `SendingSilo`/`SendingGrain`, `TargetSilo`/`TargetGrain`; `InterfaceType` + `InterfaceVersion`.
- Timing and context: `TimeToLive` (relative, so expired messages are dropped); `RequestContextData` (an ambient key/value bag that flows across calls, used for tracing, call-chain ids, placement hints).
- Directory fix-ups: `CacheInvalidationHeader`.
- Flags: ReadOnly, AlwaysInterleave, Unordered, IsLocalOnly, SuppressKeepAlive, SystemMessage.
- Rejection types: Transient, Overloaded, Unrecoverable, GatewayTooBusy, CacheInvalidation.
- The body is the generated `IInvokable` (method id plus arguments), deserialized lazily.

**Routing**
- The sender resolves the address from its cache or the directory and sends. If the activation is gone, the receiver forwards it (counted in `ForwardCount`) or rejects it with cache invalidation.
- Clients connect to *gateways*, by default on every silo.
- **Delivery is at-most-once by default.** Retries are opt-in. Source: the 2014 critique, corrected by the Orleans team in its comments (https://theburningmonk.com/2014/12/a-look-at-microsoft-orleans-through-erlang-tinted-glasses/).

**Scheduler**
- Each activation has an `ActivationTaskScheduler` backed by a `WorkItemGroup`: a queue of Tasks that implements `IThreadPoolWorkItem` and **schedules itself onto the shared .NET ThreadPool**, running queued tasks one at a time.
- Orleans 1.x/2.x used its own dedicated thread pool. The 2014 paper describes "a small number of compute threads, usually equal to the number of CPUs." Exactly when it moved to the ThreadPool (around 3.x) is unverified.
- Blocking calls inside grains starve the shared pool, and the membership health monitor treats thread-pool latency over 1 s as unhealthy.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/implementation/scheduler

**Backpressure and load shedding**
- `LoadSheddingOptions` (renamed from `LoadSheddingLimit` to `CpuThreshold` in 10.0) makes gateways reject client requests above a CPU threshold.
- Per-activation queue-length warning and hard limits exist (`RequestQueueDelayWarningTime` etc., defaults raised in 9.2). From memory, `MaxEnqueuedRequestsHardLimit` can produce `Overloaded` rejections.
- There is no general credit-based flow control in grain-to-grain RPC. Streams have their own (section 9).

**Performance**
- The Orleans 7 blog reports hosted-client throughput rising from about 1.5 M msg/s (3.x) to "up to 4.5 M msg/s." The test setup is unspecified. https://devblogs.microsoft.com/dotnet/whats-new-in-orleans-7/
- The 2014 paper reports about 130 k Halo 4 Presence heartbeats/s on 25 servers (about 5,200 per 8-core server, each heartbeat being 2 or more RPCs), scaling nearly linearly to 125 servers and flat from 2 k to 2 M actors.
- **I found no authoritative current "calls/sec per silo" figure.** The repo's `test/Benchmarks` is the place to measure.

---

## 7. Serialization, codegen and versioning

**Orleans 7 serializer** (it came from Reuben Bond's Hagar project, https://github.com/ReubenBond/Hagar)
- **Tags.** Protobuf-like tag-length encoding. A 1-byte tag packs a 3-bit wire type, a 2-bit schema type and a 3-bit field id; larger ids are encoded after it.
- **Wire types:** VarInt, TagDelimited, LengthPrefixed, Fixed32/64, Reference, Extended.
- **Schema types:** Expected, WellKnown (int id), Encoded (type name), Referenced.
- **Self-describing.** Every field can be skipped without its schema, which is what makes version tolerance possible.
- **Inheritance.** Each inheritance level is serialized as its own field group, so `[Id(0)]` can repeat across base and derived classes.
- **Fidelity.** It preserves object identity and cycles (Reference wire type) and the dynamic runtime type (polymorphism).
- Sources: https://learn.microsoft.com/en-us/dotnet/orleans/host/configuration-guide/serialization, https://devblogs.microsoft.com/dotnet/whats-new-in-orleans-7/

**Rules** (Protobuf-like)
- Types opt in with `[GenerateSerializer]` and stable `[Id(n)]` members.
- `[Alias("...")]` provides a rename-safe, globally unique type name; generics need a backtick arity.
- Allowed:
  - add or remove fields anywhere;
  - widen or narrow numerics, with narrowing throwing on overflow.
- Not allowed:
  - change signedness;
  - change field types;
  - change field ids;
  - change the base class.
- Foreign types use **surrogates**: an `IConverter<T,TSurrogate>` registered with `[RegisterConverter]`, plus `IPopulator` when the type is in a hierarchy.
- Fallback codecs exist for System.Text.Json, Newtonsoft, MessagePack (8.2) and Protobuf.

**Isolation by copying**
- Arguments are **deep-copied** even for local calls, using generated copiers.
- `[Immutable]` types and members, or the `Immutable<T>` wrapper, skip the copy.
- The 2014 paper measured the cost at 4.3% for a byte[], 9.5% for a dictionary and **47.7%** for nested mutable graphs.

**Code generation**
- Roslyn **source generators** (`Microsoft.Orleans.CodeGenerator` via the `Microsoft.Orleans.Sdk` package) replaced MSBuild-time codegen and "Application Parts" in 7.0.
- They generate serializers, copiers, activators, grain reference proxies and `IInvokable` request types.
- Analyzers enforce the rules (for example ORLEANS0004 became an error in 9.2).

**Pain points**
- `CodecNotFoundException` for types from NuGet packages, records inside immutable collections, or missing nested codecs. Examples: #8312, #8302, #8372, and #10300 "Codec not found since upgrade to 10.2.x."
- The 3.x→7 move was a **wire-incompatible, no-rolling-upgrade** break. 7→10 is also "not recommended" to roll.

**Interface versioning**
- `[Version(n)]` on the interface. Defaults: BackwardCompatible (v1 can call v2, not the reverse) and random placement among compatible silos.
- An incompatible existing activation is **deactivated and re-placed**.
- Selectors are AllCompatibleVersions, LatestVersion and MinimumVersion. Strategies include StrictVersion and AllVersionsCompatible.
- Not supported for stateless workers or stream interfaces.
- This is what enables heterogeneous clusters and rolling upgrades.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-versioning/grain-versioning

---

## 8. Persistence

**`IPersistentState<T>`** (https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-persistence/)
- State is injected with `[PersistentState("name","provider")]`, and a grain can have several named states on different providers.
- It loads **automatically before `OnActivateAsync`**. A failed load fails the activation.
- **Writes are explicit** (`WriteStateAsync`). Nothing is auto-flushed.
- The provider API is a simple `Read/Write/Clear(stateName, grainId, IGrainState<T>)`.

**Concurrency control**
- Providers *should* set an opaque **ETag** and fail mismatched writes with `InconsistentStateException`.
- This is the real safety net against duplicate activations: the stale twin's write fails.
- Fencing is entirely the provider's job.

**Storage format**
- The default state serializer is JSON (Newtonsoft) through `IGrainStorageSerializer`.
- 10.3 introduced a default JSON type allow-list, a behavior change.
- A log-structured grain storage provider arrived in 9.2 (#9450).

**Event sourcing**
- `JournaledGrain<TState,TEvent>`: `RaiseEvent` and `ConfirmEvents`, with `TentativeState` versus confirmed `State`.
- Log-consistency providers: StateStorage (snapshots), LogStorage (full log; docs warn it is not for production) and CustomStorage.
- Supports replicated instances and notifications, a legacy of multi-cluster. The docs say the provider list may change.
- Source: https://learn.microsoft.com/en-us/dotnet/orleans/grains/event-sourcing/

**New in 10.x preview: Orleans.Journaling**
- Durable data structures inside a grain (`IDurableDictionary`, `List`, `Set`, `Queue`, `Value`) backed by a per-grain journal.
- The format is JSON Lines; backends are Azure, Redis and S3 Express.
- APIs are churning: 10.4 renamed the state-machine contracts in #11319.
- This is effectively Orleans growing a per-actor WAL.

---

## 9. Timers, reminders, observers, streams, broadcast channels

**Timers vs reminders** (https://learn.microsoft.com/en-us/dotnet/orleans/grains/timers-and-reminders)

| | Timers | Reminders |
|---|---|---|
| Durability | In-memory, per activation; lost on deactivation or crash | The definition is persisted; individual ticks are not |
| Restarts and outages | Do not survive | Survive full restarts, but **ticks during an outage are missed** |
| Activation | Run inside the existing activation | Reactivate the grain |
| Period | The period starts after the callback's Task completes, so ticks never overlap | Meant for minutes or more |
| Infrastructure | — | Reminder service is partitioned across silos by a hash ring over grain ids (from memory); providers are Azure Table, ADO.NET, Redis, Cosmos, in-memory |

- **Durable Jobs** (10.x preview) adds precise one-shot scheduled jobs with retries, poison-shard detection and provider migration.

**Observers** (https://learn.microsoft.com/en-us/dotnet/orleans/grains/observers)
- A client turns a local object into an addressable reference with `CreateObjectReference`.
- Observers are "inherently unreliable." `ObserverManager<T>` expires subscriptions, so clients must resubscribe periodically.
- They are non-reentrant, and you must call `DeleteObjectReference` or leak memory.

**Persistent streams** (https://learn.microsoft.com/en-us/dotnet/orleans/implementation/streams-implementation/)
- Producers enqueue directly to a partitioned queue: Event Hubs, Azure Queue, SQS (FIFO in 10.3), Kinesis (10.3), ADO.NET, memory.
- **Pulling agents** run inside silos, one per queue partition, as *SystemTargets* (non-virtual, runtime-created grains).
- **Queue balancers** assign partitions to agents: consistent-ring, lease-based or deployment-based.
- An agent pulls into an `IQueueCache` with per-consumer cursors and resolves subscribers via the PubSub rendezvous grain.
- It delivers **one event or batch at a time per consumer, awaited**. That is natural backpressure. When the cache fills, the agent slows dequeueing and never drops events.
- **Subscriptions.**
  - Explicit subscriptions are persisted in PubSub storage.
  - Implicit subscriptions use `[ImplicitStreamSubscription("ns")]`: every grain whose key equals the stream key is auto-subscribed and activated, with no PubSub state.
- **Guarantees.** "Once the consumer has subscribed… it will see all events generated after it has subscribed." Sequence tokens allow rewind where the queue supports it. Delivery is effectively at-least-once, with dedup left to the app (my reading).

**Broadcast channels** (7.0)
- Replaced SimpleMessageStreams. Implicit-subscription only, direct grain calls, optional fire-and-forget.

---

## 10. Transactions

**Papers**
- Tech report "Transactions for Distributed Actors in the Cloud" (Eldeeb & Bernstein, MSR-TR-2016-1001): https://www.microsoft.com/en-us/research/wp-content/uploads/2016/10/EldeebBernstein-TransactionalActors-MSR-TR-1.pdf
- Production design: "Cloud Actor-Oriented Database Transactions in Orleans" (Eldeeb, Burckhardt, Bond, Cidon, Yang, Bernstein), **PVLDB 17(12), 2024**: http://www.cs.columbia.edu/~junfeng/papers/orleans-vldb24.pdf

**How it works**
- **Programming model.** Opt-in by composition: inject `ITransactionalState<T>` and use `PerformRead` / `PerformUpdate`. Methods carry `[Transaction(TransactionOption.Create|Join|CreateOrJoin|Supported|NotAllowed|Suppress)]`. Since 7.0, clients can start transactions through `ITransactionClient.RunTransaction`.
- **No extra infrastructure.** No separate TM service or sequencer, a user requirement. One participant grain acts as the transaction manager and writes the commit record to its own storage. Single-grain transactions collapse 2PC.
- **Isolation.** Serializable, via 2PL with timestamps, plus 2PC over **pluggable** storage (Azure Table, with Cosmos open-sourced alongside the paper).
- **Key trick: distributed early lock release.** All locks are released during phase one of 2PC. Commit dependencies are tracked to cascade aborts. This gives pipelined commit and a distributed group commit.
- **Reconnaissance queries** (experimental). The transaction first runs as a lock-free repeatable-read dry run to prefetch state and learn the participant set. Locks are then taken in a global order to avoid deadlock. Timeouts remain the fallback.
- **Motivation.** Cloud storage writes take about 20 ms, so classic 2PL/2PC caps a hot item at about 25 TPS. Deadlock-timeout aborts were the top user complaint, because locking is invisible in the programming model.

**Performance and adoption**
- Overhead table, in-memory storage, as best I could parse the PDF layout: plain writes about 430k, persistent about 126k, transactional about 46k TPS for single-grain workloads; about 212k / 61k / 11k for two-grain workloads. Transactions carry heavy overhead because they deep-copy state.
- On a hot single grain they beat both 2PL/2PC and plain persistent grains.
- A 2026 Bernstein retrospective notes that the early ELR description was incomplete and the first implementation was incorrect for read-only transactions, so later designs changed. Source: https://arxiv.org/pdf/2605.20466, seen only in a search snippet, **not verified in full text**.
- Practitioners report the feature as restrictive (https://dashdevs.com/blog/microsoft-orleans-a-leverage-for-financial-software-development/). Active stress-test bugs remain, for example #10476 (rare data loss after a DynamoDB conflict).
- **My judgment: niche adoption.** I found no adoption statistics.

---

## 11. Other features

- **Grain extensions.** Attach extra interfaces to an activation at runtime (`IGrainExtension`); used internally by streams and the dashboard. https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-extensions
- **Grain services.** One partitioned service per silo, owning a ring range of grain ids. The reminder service is the canonical example. https://learn.microsoft.com/en-us/dotnet/orleans/grains/grainservices
- **Call filters.** Incoming and outgoing interceptors: `AddIncomingGrainCallFilter` / `AddOutgoingGrainCallFilter`, or per-grain `IIncomingGrainCallFilter`. `AddGrainCallFilter` was removed in 10.0. https://learn.microsoft.com/en-us/dotnet/orleans/grains/interceptors
- **Observability.** Since 7.0 it uses .NET Meters (`Microsoft.Orleans`) and ActivitySources (Application, Lifecycle, Storage, Runtime), all OpenTelemetry-compatible. Trace context propagates via `AddActivityPropagation()`.
- **Dashboard.** Official `Microsoft.Orleans.Dashboard` in 10.0 (preview), adopted from the OrleansContrib community dashboard. It shows silos, per-method profiling, reminders, live logs and grain-state inspection. https://learn.microsoft.com/en-us/dotnet/orleans/dashboard/
- **Testing.**
  - `TestCluster`: multi-silo, in-process by default, multi-process capable.
  - `InProcessTestCluster` (9.x+): delegate-configured, can add or remove silos dynamically.
  - Mocks and OrleansTestKit.
  - https://learn.microsoft.com/en-us/dotnet/orleans/implementation/testing
- **Client vs co-hosted.**
  - External clients connect through gateways. Client observers route via the local gateway (9.1).
  - Co-hosting (silo plus ASP.NET Core in one process) is the common modern pattern; every silo exposes `IClusterClient`/`IGrainFactory`.
- **Aspire (8.0+).** `AddOrleans("cluster").WithClustering(redis).WithReminders(...).WithGrainStorage(...)` in the AppHost injects configuration into silos.
- **Geo-distribution.**
  - The 1.x "multi-cluster" support (gossip between clusters, Global Single Instance protocol, `[OneInstancePerCluster]`) is **gone**. The docs page now redirects, and the API exists only in the 2.0/3.0 API browser.
  - The exact removal version is **unverified**; one source says v2, and the API browser suggests traces in 3.0.
  - Today, geo-distribution means separate clusters per region.

---

## 12. Criticisms and pain points

1. **Single activation was only eventual for about 10 years.**
   - Duplicates appear during membership churn, and the "loser" may have written stale state; only ETags protect you. The 2014 paper says so directly, and see issue #8242.
   - The strong directory is opt-in, experimental and recently hardened, and had a 10.2 duplicate-activation regression (#11512).
2. **Deadlocks from non-reentrancy.**
   - Call cycles hang until timeout, with no detection.
   - Reentrancy fixes liveness but brings back interleaving races across awaits (the docs' `[Reentrant]` counter example).
   - Timer interleaving defaults flipped in 8.2, a source of subtle bugs.
3. **Cooperative scheduling.** A blocking or CPU-heavy grain starves the shared ThreadPool and can get its silo voted dead. Contrast Erlang's preemption (https://theburningmonk.com/2014/12/a-look-at-microsoft-orleans-through-erlang-tinted-glasses/).
4. **Errors don't roll back.** An exception returns to the caller but leaves partially mutated in-memory state ("breaking the atomicity of operations," same source). There is no supervision or "let it crash."
5. **At-most-once messaging** and no FIFO ordering.
6. **Latency from random placement and directory hops.**
   - Most calls cross silos. Issue #9400 shows latency rising with silo count even for "local" child grains: ParentRandom + PreferLocal children reached 4.8x latency at 2 hosts and 7x at 6 (Reuben Bond's simulation).
   - Cold activation costs a directory registration plus a state load. This motivated repartitioning, migration and ResourceOptimized placement.
7. **Serialization.** Mandatory annotations, `CodecNotFound` surprises across packages, deep-copy cost, and wire breaks between majors (3→7 needed a new cluster).
8. **Membership ceiling.** About 200 silos proven; serialized table writes; an external store is required for joins and evictions.
9. **Observers are unreliable**, and transactions are slow and complex.
10. **Docs lag behind code.** I found multiple contradictions: the default directory, `CancelRequestOnTimeout`, and which version the rebalancer shipped in.

**Benchmarks.** See section 6. I did not find independent, current per-silo calls/sec numbers.

---

## 13. Key papers

- **Orleans: Cloud Computing for Everyone** (Bykov, Geller, Kliot, Larus, Pandya, Thelin), **SoCC 2011**. https://www.microsoft.com/en-us/research/publication/orleans-cloud-computing-for-everyone/
  - The pre-virtual-actor design: grains with isolated state, async promises, and *multiple activations with lightweight transactions and reconciliation* for a consistent view.
  - Shows the road not taken: replicated activations plus merge.
  - The related MSR tech report is "Orleans: A Framework for Cloud Computing" (2010).
- **Orleans: Distributed Virtual Actors for Programmability and Scalability** (Bernstein, Bykov, Geller, Kliot, Thelin), **MSR-TR-2014-41**. https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/Orleans-MSR-TR-2014-41.pdf
  - Introduces virtual actors: perpetual existence, automatic instantiation, location transparency, automatic scale-out (stateless workers).
  - Describes the DHT directory with "eventual single activation" chosen deliberately for availability, cooperative turn scheduling and deep-copy isolation.
  - Evaluated with Halo 4 Presence and Statistics.
- **Optimizing Distributed Actor Systems for Dynamic Interactive Services** (Newell et al., **EuroSys 2016**, "ActOp").
  - Distributed graph partitioning that migrates communicating actors together without any node holding the full graph, plus queueing-model thread tuning.
  - Up to 75% better p99 latency and 2x throughput.
  - Basis of the 8.2 repartitioner.
- **Transactions for Distributed Actors in the Cloud** (Eldeeb & Bernstein, MSR-TR-2016-1001).
  - Prototype ACID over pluggable cloud storage using lock release in 2PC phase one plus batching.
  - Up to 20x over 2PL/2PC.
- **Indexing in an Actor-Oriented Database** (Bernstein, Dashti, Kiefer, Maier, **CIDR 2017**). https://www.cidrdb.org/cidr2017/papers/p29-bernstein-cidr17.pdf
  - Lays out the actor-oriented database (AODB) vision and implements fault-tolerant secondary indexes over actor state (including over active actors) in Orleans.
- **Geo-Distribution of Actor-Based Services** (Bernstein, Burckhardt et al., **OOPSLA 2017**). https://www.microsoft.com/en-us/research/wp-content/uploads/2017/10/Geo-Orleans-OOPSLA17.pdf
  - "Geo" caches actor state across datacenters with a coherence protocol keeping a single latest version, and supports linearizable or eventual consistency per actor.
  - Batching linearizable storage access gave 7x on an order-processing workload.
  - It became the multi-cluster / JournaledGrain replication features.
- **Actor-Oriented Database Systems** (Bernstein, **ICDE 2018** keynote). https://www.microsoft.com/en-us/research/wp-content/uploads/2018/04/ICDE2018keynote.pdf
  - Argues actor frameworks should grow database features (persistence, transactions, indexing, streams, geo-replication) over pluggable storage.
- **Cloud Actor-Oriented Database Transactions in Orleans** (**PVLDB 2024**). The production transaction design (section 10): distributed ELR with commit dependencies, pipelined 2PC, reconnaissance queries, and lessons about deployability mattering more than raw performance.
- **Related:** Lifeguard (HashiCorp, arXiv 1707.00788) informs membership; Virtual Synchrony and Vertical Paxos (MSR) inform the new directory.

---

## What is essential vs incidental (my judgment)

**Essential, load-bearing ideas:**
1. **Identity-addressed, always-existing actors with runtime-managed activation and collection.** References are just ids, and lifecycle is invisible to callers. This is *the* idea; everything else serves it.
2. **A single-activation directory separating "where" from "who."** Placement decides once and the directory makes it sticky. That allows any placement policy and migration without rehashing. The important lesson is that consistency of this map is the crux. Orleans chose availability first and is now retrofitting view-synchronous ownership plus leases. With Raft you can start from strong, view-numbered range ownership.
3. **A totally ordered membership view with a peer-to-peer failure detector and self-fencing.** Detection is local (probes, indirect probes, health-aware timeouts); agreement is outsourced (CAS table, or Raft for you); a declared-dead node kills itself.
4. **Turn-based single-threaded execution per activation, non-reentrant by default, with explicit and scoped opt-in interleaving.** That covers ReadOnly, AlwaysInterleave, predicates and especially call-chain reentrancy. Copy it, and consider adding real cycle detection, which Orleans lacks.
5. **Storage as a plugin, with state loaded on activation, explicit writes and ETag fencing.** ETags are the actual correctness backstop against duplicates. Keep fencing tokens, ideally tied to the Raft epoch or lease.
6. **Version-tolerant, schema-evolving wire format plus versioned interfaces.** Field-id tagged, skippable encoding plus per-interface versions enable rolling upgrades and heterogeneous clusters. Orleans broke the wire twice; design it in on day one.
7. **Cheap local placement plus asynchronous global optimization through live migration.** Resource-aware placement plus migration-based repartitioning (top-K edge sketch, pairwise greedy exchange) and rebalancing (entropy). The migration primitive (dehydrate/rehydrate) is the enabler.
8. **Cooperative cancellation and deadlines propagated across calls**, a late addition in 9.x/10.x that you should build in from the start.

**Incidental (copy only if needed):**
- Specific key kinds.
- The `Grain<T>` base class.
- Stream providers, pulling agents and queue balancers. These are valuable but form a separable subsystem.
- Broadcast channels, observers, JournaledGrain and the legacy multi-cluster.
- ACID transactions: impressive but niche and heavy.
- Deep-copy-on-local-call. Rust ownership makes this largely unnecessary.
- The .NET ThreadPool scheduler details.
- Dashboard and Aspire.

**Flagged as unverified or conflicting:**
- The default `ResponseTimeout` of 30 s is from memory.
- `CancelRequestOnTimeout` default: true or false depending on the page.
- The rebalancer: 9.0 PR versus "10.0+" in the docs.
- The strong directory: "superseded in 9.0" versus "opt-in preview in 10.0".
- The version in which multi-cluster was removed.
- When the ThreadPool scheduler switch happened.
- The column mapping of the transaction overhead table.
- The ELR-correctness remark from the 2026 retrospective.
- The reminder-service partitioning details.
