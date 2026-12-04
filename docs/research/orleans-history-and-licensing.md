# Orleans: licensing, version history and lessons

Research note, 2026-12-04. It covers three things:

- whether Raftor may learn from or port the Orleans source;
- what Orleans changed from 1.x onward and why;
- what other virtual-actor and sharding systems learned.

It complements [`orleans-to-rust.md`](orleans-to-rust.md), whose sources only cover Orleans 7.0
to 10.4.

Each claim is tagged **[V]** (verified against the cited source), **[P]** (partly verified or
from a secondary source) or **[R]** (recalled, not checked). This is not legal advice.

## 1. Licensing

### Facts

- **[V]** dotnet/orleans is MIT, "Copyright (c) .NET Foundation":
  <https://github.com/dotnet/orleans/blob/main/LICENSE>
- **[V]** The source was first published in January 2015, under MIT from the first commit:
  <https://devblogs.microsoft.com/dotnet/available-now-preview-of-project-orleans-cloud-services-at-scale/>
- **[V]** The 2014 public preview was distributed as binaries only.
- **[P]** No Orleans source was ever published under a non-OSI licence. The licence terms of the
  2014 preview binaries were not found. They don't matter for Raftor, because no source came with
  them.
- **[P]** MIT grants no explicit patent licence. Microsoft's .NET Patent Promise covers .NET
  runtime implementations, not Orleans, and not a Rust port:
  <https://www.ifross.org/artikel/4-shifty-details-about-microsofts-open-source-net>
- **[R]** The papers listed below are copyrighted by Microsoft or ACM. The ideas, algorithms and
  protocols in them are not protected by copyright.
  - MSR-TR-2014-41
  - SoCC 2011
  - OOPSLA 2017 Geo-Orleans
  - PVLDB 2024 transactions

### Rule for Raftor

1. **Ideas, designs, papers and documentation are free to learn from and to implement.** Cite
   the papers; don't copy their text or figures.
2. **Reading the Orleans source for understanding is fine.**
3. **Translating Orleans code into Rust creates a derivative work.**
   - MIT allows this, as long as the MIT notice and "Copyright (c) .NET Foundation and
     Contributors" travel with it:
     - add an `SPDX-FileCopyrightText` line to the ported file;
     - add the MIT text under `LICENSES/`;
     - mention the origin in the README.
   - MIT-licensed parts are compatible with Raftor's EUPL-1.2 / MIT / Apache-2.0 tri-licence.
4. **Patents:** the risk is low, but MIT gives no patent grant. Do a freedom-to-operate check
   before relying on ported code in a commercial product.

## 2. What changed across Orleans versions, and why

| Version | Change | Reason or lesson | Raftor |
|---|---|---|---|
| 2.0 (2018) **[V]** | .NET Standard; programmatic configuration and DI instead of XML; explicit assembly registration instead of folder scanning; a `Core.Abstractions` package for grain code; Microsoft.Extensions.Logging | Line up with ASP.NET Core; scanning and XML were fragile | Matches explicit `Node::builder().grain::<G>()` (ADR 0008) |
| 2.0 **[R]** | Static `GrainClient` removed in favour of `ClientBuilder` / `IClusterClient` | Global static state broke tests and multi-client processes | No global registry (ADR 0008 rejects `linkme`/`inventory`) |
| 2.x **[P]** | Multi-cluster / geo-distribution (OOPSLA'17) removed | Complexity, low use | Out of scope |
| 3.0 (2019) **[V]** | Networking rewritten (Bedrock); TLS; full-duplex connections; protocol-version negotiation; versioned immutable membership snapshots; connections from dead-declared silos refused | The old stack couldn't take TLS; gossip converged slowly | ADR 0009 handshake (cluster id, protocol version) |
| 7.0 (2022) **[V]** | Deliberate wire break. GrainId became a string `type/key`; new version-tolerant serializer; source generator; streams, reminders and transactions moved out of core; SimpleMessageStream removed; OpenTelemetry; POCO grains | The old composite GrainId couldn't express generic grains; the old serializer broke when a field was added; transactions taxed every call | ADR 0008 (explicit ids, field-tagged bilrost); streams and transactions stay out of v1 |
| 7.0 **[V]** | Call-chain reentrancy (`AllowCallChainReentrancy`) | Non-reentrant defaults deadlock on cycles | ADR 0005 fails cycles fast with `Deadlock` instead |
| 7.2 / 8.x **[V]** | Live grain migration (7.2), `RegisterGrainTimer` non-interleaving by default (8.0), activation repartitioning (8.2, experimental) | Interleaving timers caused bugs **[R]** | ADR 0005 amended: timer callbacks run as exclusive turns |
| 9.0 (2024) **[V]** | Strongly consistent grain directory (PR #9103); memory-based activation shedding; failure detection lowered from 10 min to 90 s | See below | Validates ADRs 0002 and 0003 |
| 10.x **[V]** | Built-in dashboard; `CancelRequestOnTimeout` now defaults to false | — | — |

### The directory lesson (the most relevant to Raftor)

**[V]** Sources:

- <https://github.com/dotnet/orleans/issues/2428>
- <https://learn.microsoft.com/en-us/dotnet/orleans/implementation/grain-directory>

The original directory was an eventually consistent DHT that favoured availability. It
"temporarily violates the single-activation guarantee": a silo already declared dead, but not
yet aware of it, can still host grains. Strongly consistent storage writes were the fallback, so
"only one can win".

How the 9.0 directory works:

- a consistent-hash ring, 30 virtual ranges per silo, and a monotonically increasing membership
  view number;
- on a view change, ranges are sealed, snapshotted and handed to the new owner;
- every request carries a view number, and a mismatch causes a retry;
- on a crash, the new owner queries every silo for its registrations.

What 9.0 still leaves open:

- **No lease**, so an evicted silo that keeps running is not covered.
- **Hold periods** after failures, which deliberately trade availability for consistency.
- **Missed views**: silos can skip intermediate views, which forces recovery. "All silos see all
  views" is named as future work.

**What this means for Raftor**

- Raftor's Raft log gives every node every view in order, which is the property Orleans names as
  future work.
- Epochs play the role of view numbers, and the two-phase Handoff (ADR 0010) is range sealing
  and handoff.
- The gap Raftor still has to close is the same one Orleans has: a cut-off node that keeps
  running. ADR 0004's lease closes it, provided crash reassignment waits for the lease to expire
  (ADR 0010, amended).

### Other things Orleans removed or regretted

- **[V]** SimpleMessageStream was removed "to avoid confusion": it had the persistent-stream
  interface but not the same semantics.
- **[V]** `[Unordered]` is obsolete: ordering "was never guaranteed".
- **[P]** The EventSourcing log-consistency docs still say "will change soon", a sign that area
  sees little investment.
- **[R]** Streams (pulling agents, queue balancers, rewind) are widely seen as the most complex
  subsystem.
- **[R]** Transactions see little adoption.

## 3. Other systems

- **Dapr [V].**
  - Placement is a Raft (hashicorp) state machine holding membership and hash tables. The leader
    pushes versioned tables to sidecars. The data path never touches Raft.
  - Placement is due to be deprecated in v1.21 in favour of the Scheduler with rendezvous
    hashing.
  - It is Raftor's closest analogue, except that it has no fencing.
  - Sources: <https://docs.dapr.io/concepts/dapr-services/placement/>
- **Akka Cluster Sharding [V].**
  - Fixed shard count; a singleton coordinator; throttled rebalancing.
  - It warns that a bad downing strategy creates duplicate entities "one in each separate
    cluster".
  - Lesson: ownership must be fenced by consensus or a lease.
  - Sources: <https://doc.akka.io/libraries/akka-core/current/typed/cluster-sharding.html>
- **Proto.Actor [P].**
  - The partition identity lookup allows duplicates during topology changes and split brain.
  - A DB-backed lookup exists for strong consistency.
- **Temporal / Cadence [P].**
  - Fixed shards placed through Ringpop gossip.
  - A per-shard RangeID acts as a fencing token checked in the database.
  - Uber later moved to explicit ownership records (Shard Manager).
  - Sources: <https://www.uber.com/blog/introducing-shard-manager/>

**Takeaways for Raftor, all already reflected in the ADRs:**

- explicit ownership records in consensus, not derived from a ring;
- a fencing epoch on every write and request;
- many more shards than nodes;
- graceful handoff plus crash recovery;
- a bounded lifetime for an evicted node (the lease).
