# Grain directory and single activation: Orleans, papers, and Raftor

Research note, 2026-12-07. It answers three questions:

- How does Orleans keep its grain directory, and how does it guarantee one activation per grain?
- Which papers solve the same problems, and do they solve them better?
- What should Raftor adopt, change or leave out?

Earlier notes cover part of this ground:
[`orleans-to-rust.md`](orleans-to-rust.md),
[`orleans-history-and-licensing.md`](orleans-history-and-licensing.md) and
[`sources/orleans-internals.md`](sources/orleans-internals.md). This note re-checks their
directory claims against primary sources and adds the papers.

Each claim has a tag:

- **[V]**: verified. I read the cited source for this note.
- **[P]**: partly verified. I read only an abstract, a search snippet or a secondary source.
- **[U]**: unverified. It comes from memory and I did not check it.

## 1. Summary

1. **Orleans is moving to Raftor's design.** Its strongly consistent directory (9.0) uses
   totally ordered membership views, range sealing and snapshot transfer. Since August 2026
   it also uses "lease holds" after a crash. Raftor gets the ordered views from Raft and
   already waits for a Lease after every Epoch change. [V]
2. **Raftor's Lease has a gap that Orleans also has.** The Lease is renewed by contact with
   the Raft leader. Contact does not prove that the node applied the log. ADR 0003 assumes
   that a node that holds its Lease applies the log promptly. Nothing checks this. LeaseGuard
   (arXiv 2025) shows that a lease tied to the log avoids this class of error. [V]
3. **Fencing tokens must reach every store write.** Grain State is fenced by Epoch. Reminder
   `save` and `remove` are not. A deposed owner can still remove a reminder that the new
   owner registered. [V, from the code]
4. **Only the keys that move need to wait.** Slicer's "bridge lease" keeps unchanged slices
   available during a reassignment. Raftor retires placed activations on every split, but a
   split does not change the owner and does not lose the directory. [V]
5. **Do not copy Orleans' membership or ring.** Orleans needs voting, IAmAlive rows and range
   recovery because it lacks a consensus log. Raftor has one. The parts worth copying are
   smaller: lease holds that start at the estimated failure time, piggy-backed cache
   invalidation (already in #141), and recovery that keeps the newer registration. [V]

## 2. How Orleans does it

### 2.1 Membership

Source: <https://learn.microsoft.com/en-us/dotnet/orleans/implementation/cluster-management>
(page dated 2026-06-29).

- **Table.** Every silo writes a row to a durable `IMembershipTable`. The key is
  `ip:port:epoch`, and the epoch is the start time. A restarted silo is a new silo. [V]
- **Probes.** Silos probe each other over the data connections. In 9.x and 10.x each silo is
  monitored by 10 others (3 in 7.x and 8.x). Probes go every 10 s. 3 missed probes cause a
  suspicion. [V]
- **Votes.** A suspicion is a timestamped write into the target's row. 2 suspicions within
  180 s declare the silo dead. Each write is a read-modify-write with ETag CAS. [V]
- **Total order.** A membership-version row is bumped in the same atomic write. This gives a
  total order of views. The directory relies on it. [V]
- **Self-fencing.** "Once the silo learns it's dead (by reading its new status from the
  table), it terminates its process." Until it reads that status, it keeps running. [V]
- **Lifeguard.** `LocalSiloHealthMonitor` scores the silo's own health from thread-pool
  latency, timer accuracy and probe results. An unhealthy silo uses longer probe timeouts.
  Indirect probes go through a random intermediary. [V]
- **IAmAlive.** A timestamp written every 30 s, for diagnostics and disaster recovery. A
  joining silo ignores silos that missed 3 periods. The same page still has an older
  paragraph that says IAmAlive is for diagnostics only, written every 5 minutes. The page
  contradicts itself. [V]
- **Detection time.** About 15 s with the defaults, per the docs. [V]

### 2.2 The eventually consistent directory

- The 2014 technical report says: "In failure-free times, Orleans guarantees that an actor
  only has a single activation. However, when failures occur, this is only guaranteed
  eventually." Two partitions can each register an activation. One is dropped once membership
  settles. Microsoft chose availability over consistency.
  <https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/Orleans-MSR-TR-2014-41.pdf>
  [P: quoted from `sources/orleans-internals.md`, not re-read]
- Reuben Bond (2022, issue #2428): storage writes are the real fence, "only one can win".
  The remaining hole is a silo that others declared dead but that has not noticed yet.
  Clock skew, VM migration and long GC pauses can still let two hosts believe they own a
  grain. <https://github.com/dotnet/orleans/issues/2428> [V]

### 2.3 The strongly consistent directory (9.0 and later)

Source: <https://learn.microsoft.com/en-us/dotnet/orleans/implementation/grain-directory>
(page dated 2026-01-27), and the source of `GrainDirectoryPartition.cs` on `main`.

- **Basis.** "The two-phase Virtual Synchrony methodology", "with similarities to Vertical
  Paxos". [V]
- **Partitioning.** A consistent-hash ring with 30 ranges per silo, as in Dynamo. [V]
- **Normal phase.** A partition serves requests with no coordination. Requests carry the
  caller's view number and responses carry the partition's. A mismatch causes a sync and a
  retry. [V]
- **View change.** Versioned range locks, like the "wedges" of virtual synchrony. The old
  owner seals the range and snapshots it. The new owner pulls the snapshot and starts
  serving. The old owner then deletes the snapshot. [V]
- **Crash recovery.** The new owner asks every active silo for its activations in the range.
  It also recovers when a silo missed an intermediate view. The docs name "all silos see all
  views" as future work. [V]
- **Duplicates found during recovery.** `RecoverEntry` keeps the entry with the higher
  membership version. The loser is deactivated with reason `DuplicateActivation`, in batches
  of 1000. [V, source]
- **Duplicates found at registration.** In `ActivationData`, a registration that returns
  another silo's address sets `ForwardingAddress` and deactivates the new activation. Its
  queued messages are forwarded to the winner, not rejected. [V, source]
- **Cache invalidation.** Each silo caches directory lookups. A message can carry up to 16
  `GrainAddressCacheUpdate` entries (`MaxCacheInvalidationHeaderEntries = 16`), each an
  invalid address and an optional valid one. [V, source] How the receiver applies them was
  not in the file I read. [U]
- **Opt-in or default?** The implementation page says the strong directory "superseded" the
  old one in 9.0. Issue #2428 (closed 2026-10-11) says it is enabled with
  `AddDistributedGrainDirectory` and is experimental (`ORLEANSEXP003`). The sources conflict.
  I read it as opt-in. [V for both statements]

### 2.4 Lease holds (PR #9958, merged 2026-08-05)

Sources: <https://github.com/dotnet/orleans/pull/9958>, `GrainDirectoryPartition.cs` and
`GrainDirectoryOptions.cs` on `main`.

- **Silo holds.** When a silo is declared dead after an ungraceful failure, its directory
  entries are kept until the hold expires. Its grains cannot be registered elsewhere before
  that. [V]
- **Range holds.** A partition that cannot get a snapshot from the previous owner holds the
  whole range before it recovers. Snapshots carry unexpired range holds to the next owner. [V]
- **No hold for graceful exits.** Graceful shutdowns hand over. Later commits also skip holds
  for silos that declared their own death. [V]
- **Callers wait, they do not fail.** A held registration returns "retry after" with the
  remaining time. An earlier version threw, which caused a forwarding loop. [V]
- **Duration.** The PR text says the default is `2 × ProbeTimeout × NumMissedProbesLimit`.
  The current source has `RangeLeaseDuration` with `DEFAULT_RANGE_LEASE_DURATION` = 30 s. The
  hold starts at the *estimated failure time*: the declaration time minus the
  failure-detection window. I take the source as current. [V for both statements]
- **Clocks.** Neither the PR nor the source states a clock-skew or pause bound. [V: absent]

**Correction to an earlier note.** `orleans-history-and-licensing.md` says Orleans 9 has "No
lease". That was true when it was written. PR #9958 added lease holds in August 2026.

## 3. Papers and other primary sources

### Virtual actors

**Geo-Distribution of Actor-Based Services** (Bernstein et al., OOPSLA 2017).
<https://www.microsoft.com/en-us/research/wp-content/uploads/2017/10/Geo-Orleans-OOPSLA17.pdf>
[V, §3]. The Global Single Instance (GSI) protocol extends single activation across
clusters. A cluster without an instance asks all other clusters. Concurrent requests are
arbitrated by a fixed precedence order of clusters. If replies do not come in time, the
cluster may activate "optimistically", in a `Doubtful` state, and retry the protocol
periodically. So duplicates can exist for a while and are "eventually" removed. The authors
accept this because "the latest version resides in storage anyway". A pessimistic mode
exists. For Raftor, GSI is the opposite trade-off: availability first, storage as the fence.

**Orleans: Distributed Virtual Actors for Programmability and Scalability** (MSR-TR-2014-41).
See §2.2. [P]

**Arxiv search, null result.** I searched arXiv for single activation, duplicate
activation and ownership of virtual actors. I found no paper on these topics. The hits were
on actor reference capabilities (arXiv 2502.07958), a manifesto for actor-relational
databases (arXiv 1707.06507) and transactional state across actors (SmSa, arXiv
2410.15831). None treats single activation. [V: abstracts read]

### Fencing tokens

**How to do distributed locking** (Kleppmann, 2016).
<https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html> [V]. A lease
alone is unsafe: a process can pause after it checks the lease and before it writes, for
example in a GC pause, or the clock can jump. The fix is a fencing token: a number that
grows with every grant. The client sends it with every write, and the storage rejects a
token lower than one it already saw. The storage must check it; the client cannot. Raftor's
Epoch is such a token for Grain State (ADR 0004).

**The Chubby lock service** (Burrows, OSDI 2006).
<https://research.google/pubs/the-chubby-lock-service-for-loosely-coupled-distributed-systems/>
[P: abstract]. Coarse-grained advisory locks. That Chubby gives lock holders a "sequencer"
which servers check, and a "lock-delay" after a holder fails, is [U]: the abstract does not
say so and I did not read the paper.

**Arxiv search, partial result.** Recent preprints use the same pattern: a lease carries a
growing epoch and the resource rejects older epochs (for example arXiv 2612.06559 and the
BtrLog paper, arXiv 2606.27051). [P: search snippets] They add nothing new for Raftor.

### Leases and clocks

**LeaseGuard: Raft Leases Done Right** (Davis, Demirbas, Deng; arXiv 2512.15659, 2025).
<https://arxiv.org/abs/2512.15659> [V]. A Raft leader's lease is its newest committed log
entry: each entry records the leader's clock interval when it was created. A new leader
treats the newest entry of the previous term as the old leader's lease. It may accept and
replicate writes at once, but it does not commit them until that entry is older than the
lease period ("deferred-commit writes"). It can serve reads outside the "limbo region" at
once ("inherited lease reads"). It needs bounded-uncertainty clocks; a variant with local
timers and a drift bound ε supports deferred commits but not inherited reads. The paper
criticizes heartbeat-based leases: they can keep a leader's lease alive while it makes no
progress. The paper changes only leader behaviour. Followers do not serve reads. It is
specified in TLA+.

**Paxos Quorum Leases** (Moraru, Andersen, Kaminsky; SoCC 2014).
<https://www.cs.cmu.edu/~dga/papers/leases-socc2014-abstract.html> [P: search snippets].
Read leases on an object are held by a quorum of replicas, not only the leader, so most
reads are local. A write must reach every lease holder. When a holder fails, writes to its
objects block until its lease expires.

**Bodega: Serving Linearizable Reads Locally from Anywhere at Anytime via Roster Leases**
(Hu, Arpaci-Dusseau, Arpaci-Dusseau; arXiv 2509.07158, 2025). <https://arxiv.org/abs/2509.07158>
[P: abstract]. A "roster" names the replicas that may answer reads locally. Roster leases are
"all-to-all" and generalize leader and quorum leases. Writes need a quorum that covers the
roster. Its clock assumption, bounded clock-rate drift between two nodes, is from a search
snippet only.

**Arxiv search, null result.** I found no arXiv paper on leases for shard *ownership* (as
opposed to reads) with bounded drift. Nerio (arXiv 1109.5111) and T-Lease (arXiv
2101.06485) came up but I did not read them. [U]

### Shard assignment and directories

**Slicer: Auto-Sharding for Datacenter Applications** (Adya et al., OSDI 2016).
<https://www.usenix.org/conference/osdi16/technical-sessions/presentation/adya> [V, §4.5].
A central Assigner maps key ranges ("slices") to tasks, with a growing generation number.
Clerks in clients cache assignments without a lease, because "the only harm of a transient
inconsistent assignment at the Clerk is a misrouted request bounced back for retry". Strong
consistency is optional and uses three Chubby locks per job, not one lease per key. A task
may use an assignment only while it holds a read lease on the "guard" lease, whose value is
the generation. A reassignment must recall that lease, which can mean waiting out its
expiry (median 2.6 s in their benchmark). To avoid making every slice unavailable, a
"bridge lease" keeps the slices that did not change available during the switch.

**Centrifuge: Integrated Lease Management and Partitioning for Cloud Services** (Adya,
Dunagan, Wolman; NSDI 2010).
<https://www.usenix.org/conference/nsdi10-0/centrifuge-integrated-lease-management-and-partitioning-cloud-services>
[P: abstract]. A replicated state machine assigns ranges of a consistent-hash space to
in-memory servers, together with leases. It ran in Live Mesh. It is Raftor's design in
2010: consensus owns the range map, and servers hold leases.

**Arxiv search, null result.** I found no arXiv paper that compares a consistent-hash ring
with a consensus-owned shard map for this purpose. The hits were about load balance of hash
functions (arXiv 2211.00741) and blockchain sharding. [P: snippets]

### Failure detection and membership

**Stable and Consistent Membership at Scale with Rapid** (Suresh et al.; arXiv 1803.03620,
USENIX ATC 2018). <https://arxiv.org/abs/1803.03620> [P: abstract]. Multi-process cut
detection, turned into a view change by a leaderless consensus protocol. It gives a
consistent membership view without a central table.

**Lifeguard: Local Health Awareness for More Accurate Failure Detection** (Dadgar, Phillips,
Currey; arXiv 1707.00788). <https://arxiv.org/abs/1707.00788> [P: abstract]. A slow node can
wrongly declare healthy nodes failed. Lifeguard assumes the local detector may be at fault,
and lowers false positives. Orleans' `LocalSiloHealthMonitor` is based on it (§2.1).

## 4. Comparison

| Concern | Orleans default | Orleans strong directory | Raftor |
|---|---|---|---|
| Membership | Table with CAS and probe votes | Same, totally ordered views | Raft control state (ADR 0002) |
| Every node sees every view | No | No; missed views force recovery | Yes: the Raft log |
| Directory partitioning | Ring, one arc per silo | Ring, 30 ranges per silo | 256 hash ranges, split on demand (ADR 0003) |
| Range owner | Hash of silo | Hash of silo, per view | Named in the shard table, with an Epoch |
| View or ownership change | None; duplicates resolved later | Seal, snapshot, transfer | New Epoch; directory dropped; wait `L + D` |
| Crash of a directory owner | Entries lost; re-register | Query all silos; hold range | New Epoch voids grants; wait `L + D` |
| Hold before re-placing | None | 30 s from estimated failure time | 5 s from when the owner applied the Epoch |
| Split of a range | n/a | Range moves to several owners | Placed grains retired; wait |
| Duplicate at registration | Second one deactivates | Loser forwards to winner | Cannot happen: one owner decides |
| Self-fencing | Silo kills itself when it reads "dead" | Same | Lease lost after `L` without leader contact |
| Lease proves log applied | n/a | n/a | No (openraft contact only) |
| Fencing token at storage | ETag only | ETag only | Epoch plus version (ADR 0007) |
| Fencing of reminders | Unknown [U] | Unknown [U] | Only `advance`; `save` and `remove` are not |
| Fencing token for user code | None | None | None |
| Output held until commit | No | No | Output gate (ADR 0004) |
| Caller-side cache | Yes; 16 invalidations per message | Same | Not yet (#141) |
| Pause and clock checks | Health score lengthens probes | Same | None |
| Formal model | Unknown [U] | Unknown [U] | stateright model of Handoff fencing only |

## 5. Strategy for Raftor

### Keep

- **Raft owns the shard map and Epochs.** Orleans needs range locks, recovery after missed
  views and a hold after a crash. Raftor gets ordered views from its log. Centrifuge and
  Slicer use the same split: consensus for the map, local serving.
- **The Epoch as a fencing token checked by storage, and the output gate.** This is
  Kleppmann's design. Orleans relies on ETags alone.
- **The wait of `L + D` before placing again.** It is Orleans' lease hold. Orleans starts its
  hold at the estimated failure time. Raftor starts it when the owner applied the new Epoch,
  which is later and so safer.

### Change

Each item is one GitHub issue. Only item 3 changes an accepted ADR amendment; item 1 adds a
rule to ADR 0004.

1. **Hold the Lease only while the log is applied** (#158). openraft says of
   `last_leader_contact`: "Contact does not imply a valid quorum lease or that the local log
   is caught up." ADR 0003 assumes a node with its Lease applies the log promptly. A node
   whose apply is stuck keeps its Lease and its old grants. LeaseGuard's lesson: tie the
   lease to the log, not to heartbeats.
2. **Fence reminder writes by Epoch** (#159). `save` and `remove` are unconditional. A
   deposed owner whose turn still runs can remove or restart a reminder that the new owner
   registered. `advance` is already a compare-and-set for this reason.
3. **Keep placed activations across a split** (#160). A split keeps the owner, so the
   directory is not lost. Slicer's bridge lease keeps unchanged keys available. This changes
   the "Split" rule in the placement amendment of ADR 0003 (2026-12-07, issue #127).
4. **Give grain code the Epoch as a fencing token** (#161). ADR 0002 says effects that
   bypass the runtime are not protected. A token lets users fence their own external writes,
   as Kleppmann describes.
5. **Self-fence on a detected pause or clock jump** (#162). ADR 0004's bound `D` is assumed,
   not measured. A watchdog that drops the Lease after a long gap narrows the window. It does
   not close it: a pause between the check and the write still escapes (Kleppmann).
6. **Model-check placement grants, the wait and migration** (#163). The stateright model
   covers Handoff fencing of stored grains. The placement protocol has more states and is
   checked only by unit tests. Orleans' history and LeaseGuard both show how easy leases are
   to get wrong.

Already tracked, with input from this note:

- **#141** covers the caller-side cache and directory transfer. Orleans' design is a guide:
  at most 16 invalidations per message, each "invalid address, optional valid address".
  Recovery after a crash should keep the registration with the newer Epoch and forward the
  loser's queued calls, as Orleans does.
- **#124** (SWIM). This note supports the maintainer's comment there: faster detection must
  not shorten the wait. Orleans' own hold is longer than its detection time.

### Do not

- **Do not adopt a consistent-hash ring with view-synchronous transfer.** It solves the lack
  of a consensus log. Raftor has one: Raft orders its shard map.
- **Do not activate optimistically** (Geo's `Doubtful` state). It gives up the guarantee that
  ADR 0002 makes for stored, gated grains.
- **Do not use one lease per grain.** Slicer rejects it for scale. Raftor's per-node Lease
  plus per-shard Epoch is the same idea at the right size.
- **Do not let failure detection decide ownership faster than the Lease.** See #124.
- **Do not add quorum or roster leases now.** They speed up reads of replicated data. The
  directory has one writer, the Shard Owner, and is not read through Raft. They may matter
  for replicated shard storage (ADR 0015) later.
- **Do not replace openraft's leader lease with LeaseGuard now.** Raftor's Lease is a node
  lease, not a read lease. LeaseGuard informs item 1 only.
