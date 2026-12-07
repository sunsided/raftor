# Ephemeral nodes: an application that is also a node

Research note, 2026-12-07. It answers one question: can Raftor have short-lived nodes, like
an Orleans web application that is also a silo?

Related notes: [`orleans-to-rust.md`](orleans-to-rust.md) and
[`orleans-directory-and-fencing.md`](orleans-directory-and-fencing.md).

Each claim has a tag, as in the sibling notes:

- **[V]**: verified. I read the cited source or the code for this note.
- **[P]**: partly verified. I checked only a title, a date or a summary.
- **[U]**: unverified. I could not confirm it.

The Orleans facts come from the Learn docs and GitHub. I checked the titles, states and
merge dates of the cited PRs and issues through the GitHub API, and read the body of
PR #11460. The Learn pages were read by a helper agent; their claims are tagged [P]. Nobody
read the Orleans source for this note.

## 1. Summary

1. **Co-hosting works today, but every node is a full member.** An application can run
   `raftor::Server` in its own process and call grains through `Server::node()`. That node
   then joins Raft, takes shards through balancing, may get a vote, and needs a data
   directory. [V]
2. **Each scale event churns the cluster.** A join costs several Raft entries and, through
   balancing, Handoffs that move shards to the new node. A leave hands every shard back.
   Each Handoff changes an Epoch, which retires the placed grains of that shard and makes
   new placements wait 5 s. [V]
3. **Crashed nodes are never removed.** A dead member stays in the control state and stays
   an openraft learner, so the leader keeps replicating to it. With fresh disks every
   start, ephemeral nodes would pile up as dead learners. [V]
4. **A shard-less, vote-less member is a small change.** Learners already exist and already
   serve. Placement already puts `prefer_local` grains on the calling node. What is missing
   is a role that keeps a node out of the voter set and out of shard ownership, and the
   removal of such a node when it dies. [V]
5. **Feasible, with ADR amendments.** The recommended design needs dated amendments to
   ADR 0010 (roles, voters, dead members, balancing) and ADR 0015 (replicas). Hosting only a
   subset of grain types would also need ADR 0008 and ADR 0009 amended; this note does not
   propose it for the first step.

## 2. The Orleans model

### 2.1 Co-hosting and clients

- The docs recommend co-hosting client code in the silo process with `UseOrleans` on the
  generic host. The host's DI container then supplies `IClusterClient`, and calls skip the
  gateway hop. [P] <https://learn.microsoft.com/en-us/dotnet/orleans/host/client>
- The stated costs of co-hosting are noisy neighbours, thread starvation that spreads from
  application code into grains, and coarser metrics. [P] (same page)
- An external client (`UseOrleansClient`) hosts no grains. It is a conduit to the cluster,
  typically a frontend web server. It finds gateways through the membership table. [P]
  (same page, and <https://learn.microsoft.com/en-us/dotnet/orleans/implementation/cluster-management>)

So in Orleans, "the application is a silo" is the default advice. The application process
is then a full silo: it hosts grains, it holds a directory partition, and it takes part in
membership.

### 2.2 Joining and leaving

- `SiloStatus` has the values None, Created, Joining, Active, ShuttingDown, Stopping and
  Dead. [P] <https://learn.microsoft.com/en-us/dotnet/api/orleans.runtime.silostatus?view=orleans-9.0>
- A joining silo writes its row (`ip:port:epoch`) to the membership table. It must reach
  every active silo before it becomes active. A restarted silo is a new silo. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/implementation/cluster-management>
- Failure detection uses peer probes and suspicion votes in the table. Detection takes about
  15 s with the defaults. A silo that reads that it is dead kills its own process. [P] (same
  page)
- `DefunctSiloExpiration` and `DefunctSiloCleanupPeriod` remove old dead rows from the
  table. [P] <https://learn.microsoft.com/en-us/dotnet/api/orleans.configuration.clustermembershipoptions?view=orleans-9.0>
- Deactivation hooks do not run when a silo crashes. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-lifecycle>
- The Kubernetes guide sets a long termination grace period (180 s) for graceful shutdown.
  [P] <https://learn.microsoft.com/en-us/dotnet/orleans/deployment/kubernetes>
- Membership is proven up to about 200 silos. The docs warn of trouble beyond about a
  thousand, because every change goes through one version row. [P] (cluster-management page)

### 2.3 Grains on a short-lived silo

- **Directory.** The strongly consistent directory is a hash ring, 30 ranges per silo. On a
  view change, ranges move by snapshot handoff. After a crash, the new owners ask every silo
  for its registrations and rebuild the range. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/implementation/grain-directory>
- **Directory history.** PR #9103 (merged 2024-10-16) added this directory as an
  experimental opt-in. PR #9882 (merged 2026-10-28) made it stable and the default. [V,
  titles and dates] <https://github.com/dotnet/orleans/pull/9103>,
  <https://github.com/dotnet/orleans/pull/9882>. The Learn pages disagree on which release
  made it the default. [P]
- **Churn in the old directory.** The legacy directory deactivated every activation whose
  directory entry lived on a dead silo. Issue #2656 tracked this and is closed. [V, title
  and state] <https://github.com/dotnet/orleans/issues/2656>
- **Migration.** Orleans 8 shipped live migration as a mechanism: `MigrateOnIdle`, and
  `IGrainMigrationParticipant` with dehydrate and rehydrate (PR #8452, merged 2023-06-06).
  It had no automatic policy. [V, title and date] <https://github.com/dotnet/orleans/pull/8452>
- **Migration on shutdown.** This came much later than Orleans 8. PR #11460 (merged
  2026-10-21, released in 10.4.1 on 2026-10-28) says: "Activations with queued requests
  migrate during retirement." It excludes stateless workers, `[Immovable]` grains and older
  peers. [V, PR body] <https://github.com/dotnet/orleans/pull/11460>,
  <https://github.com/dotnet/orleans/releases/tag/v10.4.1>
- So idle activations still deactivate on a graceful shutdown, and their next call
  activates them elsewhere. No doc says this directly. [U]

### 2.4 Heterogeneous clusters

- A silo hosts only the grain classes it references. All silos should reference all grain
  interfaces. Clients are not told when the set of types changes. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/host/heterogeneous-silos>
- Placement filters run before the placement strategy. Silo metadata comes from
  `UseSiloMetadata()`. `RequiredMatchSiloMetadata` fails placement when no silo matches;
  `PreferredMatchSiloMetadata` relaxes until enough candidates remain. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-placement-filtering>
  The release that introduced filters is not stated there. [U]
- `[GrainType("x")]` sets a grain type's name. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/grains/grain-identity>

### 2.5 Autoscaling pitfalls

- `UseKubernetesHosting` marks silos without a matching pod as dead. [P]
  <https://learn.microsoft.com/en-us/dotnet/orleans/deployment/kubernetes>
- Issue #9757: two silos each marked the other dead and restarted in a loop under
  Kubernetes hosting. [V, title and state] <https://github.com/dotnet/orleans/issues/9757>
- Issue #3692 ("Orleans on Kubernetes") reports duplicates and stale rows after repeated
  scaling. [P, title and state only] <https://github.com/dotnet/orleans/issues/3692>
- Issue #9225 proposed grain directory leases, so that an evicted silo stops serving. [V,
  title and state] <https://github.com/dotnet/orleans/issues/9225>
- Release 10.4.1 lists fixes for departed silos and stale peers. [P] (release page above)
- I found no primary guidance on serverless hosts such as Azure Functions. [U]

The pattern: Orleans pays for each scale event with membership writes, directory range
moves, and deactivations of grains on the departing silo. It took until late 2026 to carry
queued work across a graceful shutdown.

## 3. How Raftor works today

### 3.1 Embedding and clients

- `Server::start(config, register)` composes a whole node in the calling process and
  returns once it is a member. `Server::node()` hands out the `Node` for local calls. So an
  application can be a node today, like `UseOrleans`. [V] `crates/app/raftor/src/server.rs`
- A `Server` needs a data directory. It keeps the node id there and opens the fjall Raft
  log there. A fresh directory means a new node id. [V] `server.rs`,
  `raftor-membership/src/identity.rs`
- `Client` calls grains through a gateway without being a member. It never activates a
  grain. One-way messages fail at once. It keeps one connection to one gateway. [V]
  `crates/app/raftor/src/client.rs`, ADR 0009 (amendment 2026-12-07, gateways)
- A gateway needs `tls` with a separate client CA, or `insecure_dev`. It refuses to run
  under `mesh`. [V] ADR 0009

### 3.2 Join

A joining node asks a peer for the Cluster Id, then asks the leader to admit it. [V]
`raftor-membership/src/join.rs`, `raftor-control/src/node.rs`

| Step | Raft entries |
|---|---|
| `Command::Join` | 1 |
| `add_learner` | 1 membership change |
| `Command::Renew` (every start, `announce`) | 1 |
| `Command::Serve`, one per interface | 1 each |
| Voter change, if the voter set is short | 1 or more membership changes |

- Every joined node starts as a learner. Learners already exist and serve grains. [V]
  `tests/sim/tests/join.rs`, `tests/sim/tests/maintain.rs`
- A learner holds the Lease through `last_leader_contact`, like any follower. [V]
  `raftor-control/src/lease.rs`. No test checks this for a learner in particular. [P]
- `maintain` promotes learners whenever the voter set is below `Settings::voters`. Current
  voters are kept first, then learners by id. So a short-lived node gets a vote whenever a
  voter is missing, or whenever the cluster has fewer stable nodes than `voters`. [V]
  `raftor-membership/src/maintain.rs`
- Whether openraft runs a joint configuration for adding or removing a learner is not
  checked here. `leader_view` returns `None` during a joint configuration, so `maintain`
  pauses then. [U]

### 3.3 Shards follow every new node

- Balancing runs on the leader every 5 s. Under load it hands the busiest suitable shard
  from the most loaded node to the least loaded one. A new node has no load, so it is the
  first target. When the cluster is idle (below 100 calls per pace) it evens out shard
  counts instead. It starts nothing while any Handoff is in flight. [V]
  `raftor-balancing/src/lib.rs`, ADR 0010 (amendments 2026-12-06 and 2026-12-07)
- Each Handoff costs two Raft entries (`BeginHandoff`, `CompleteHandoff`) and at least the
  5 s drain. So shards reach a new node at most one per pace plus drain, about one per
  10 s. With 256 shards and 3 stable nodes, a fourth node would need about 64 moves to be
  even, about 10 minutes. [V for the rules; the time is my estimate]
- The crash path and the leaving path give shards to the active node that owns the fewest.
  A node with zero shards is therefore their first target too. [V]
  `raftor-handoff/src/crash.rs`, `leaving.rs`

So a member cannot stay shard-less today. Every `Active` member is a target for balancing,
crash reassignment and leaving.

### 3.4 Leave

- `Server::stop` calls `raftor_membership::leave`. The leader commits `Drain`; the node is
  then `Leaving`. It loses its vote at once. Every shard it owns starts a Handoff at once.
  Once it holds none, the leader commits `Leave` and removes it from Raft. The limit is
  60 s; after that the node exits and the crash path takes the rest. [V]
  `raftor-membership/src/leave.rs`, `maintain.rs`, `raftor-handoff/src/leaving.rs`
- Placed grains on a leaving node are not migrated. A grant holds only while its host is
  `Active`, so the host retires them once it applies `Drain`. The owner places them again
  only after the 5 s wait since it saw the host stop being active. `Node::migrate` exists,
  but nothing calls it on a leave. [V] `raftor-routing/src/placement.rs` (`granted`,
  `place`, `note`)
- Callers wait during that time instead of failing: the default call timeout is 30 s. [V]
  `raftor-activation/src/host.rs`

### 3.5 Crash

- The leader declares a node dead after `DEAD_AFTER` (5 s) of silence. Its shards go to live
  nodes under new Epochs. By then the node has lost its Lease (`L` = 3 s, `D` = 2 s). [V]
  ADR 0004 (amendment 2026-12-07), ADR 0010
- A placed grain on the dead host is placed again after the 5 s wait. So its calls wait
  about 10 s in total. [V for the rules; the sum is my estimate]
- **Dead is final, and a dead member is never removed.** `maintain` removes only `Leaving`
  members. A dead member stays in the control state and in openraft's membership as a
  learner. ADR 0010 says so on purpose: "A dead node stays dead and stays a learner, so it
  is replicated to if it comes back." [V] `maintain.rs` (`removable`), ROADMAP "Known gaps"
- With a fresh id at each start, every crashed short-lived node adds one dead learner,
  forever. The leader keeps sending it replication and heartbeats. The cost per learner is
  not measured. [V for the behaviour; the cost is unmeasured]

### 3.6 Constraints that limit what a node may host

- **Same grain types everywhere.** The handshake refuses a peer whose set of grain type
  ids differs. ADR 0008 and ADR 0009 make this a v1 rule. So a co-hosted application must
  register every grain type of the cluster. [V] `raftor-transport/src/handshake.rs`
- **Replicated shards.** Under ADR 0015 only a replica may own a replicated shard, and a
  read needs a current replica. A node that is not a replica cannot run those grains. [V]
- **Storage.** The `Server` default is `MemoryStorage`. A placed grain whose state lives in
  that memory loses it when its host leaves. ADR 0007 already requires storage that every
  owner can reach; a host of placed grains needs the same. [V] `server.rs` module docs
- **Network.** Members dial each other. The leader replicates to the node, and an owner's
  callers send granted calls to it. So a node needs an inbound address. Under `tls` its
  certificate must name the host of that address (issue #97). Ids are random, so a fresh id
  per start is fine. [V] ADR 0009 (amendment 2026-12-07, #97)

## 4. Comparison

| Aspect | Orleans | Raftor today |
|---|---|---|
| App in the same process | `UseOrleans`, recommended | `Server::start` in process; works |
| Pure client | `UseOrleansClient`, via gateways | `Client`, via one gateway; no one-way messages |
| Membership store | Table with probes and votes | One Raft group |
| Non-voting member | No votes exist; all silos equal | Learners exist, but are promoted when voters are short |
| Directory | Hash ring, 30 ranges per silo, moves on every view change | Shard Owner's memory; moves only with the shard |
| Does a new node take directory load? | Yes, always | Yes: balancing gives it shards |
| Graceful leave | ShuttingDown; deactivate; since 10.4.1 migrate activations with queued calls | `Drain`; hand off every shard; placed grains retired, not migrated |
| Crash detection | About 15 s, by votes | 5 s, by the leader |
| Dead entries | Cleaned up after `DefunctSiloExpiration` | Kept forever, as learners |
| Grain types per node | May differ; placement filters | Must be equal (v1) |
| Single activation | Strong directory with leases | Epoch fencing plus Lease (ADR 0004) |

## 5. Feasibility

### 5.1 What works today

- **Call-only applications.** Use `Client`. It costs the control plane nothing. The price is
  a gateway hop, no one-way messages, and `tls` with a client CA (no `mesh`).
- **Long-lived co-hosted nodes.** Run `Server` in the application process. This is fine for
  nodes that live for hours, like StatefulSet pods.

### 5.2 What breaks or churns with short-lived nodes

- **Shard churn.** Each join pulls shards in through balancing; each leave pushes them out.
  Each move is two Raft entries, a drain, an Epoch change, and a 5 s wait for placed grains
  of that shard. A node that lives for minutes may leave before it is balanced.
- **Voter churn.** A short-lived node can be promoted to voter, then must hand its vote
  back on leave. On a crash it is a dead voter until `maintain` replaces it.
- **Dead learners pile up.** Every crash leaves a member and a learner behind for good.
- **Placed grains are retired, not moved.** A graceful leave makes their callers wait 5 s.
  A crash makes them wait about 10 s.
- **Restart cost.** A data directory that survives keeps the id; one that does not makes a
  new member each start (and with the point above, a new dead learner after each crash).

### 5.3 Recommended design: an ephemeral member

An **ephemeral member** is a node that joins Raft as a learner, never votes, owns no shard,
and hosts only placed grains. It runs grains of its own callers through `prefer_local`, and
calls any other grain as a member does. Steps:

1. **Role in the control state.** Keep the status `Active`. Every placement check matches
   on `Status::Active`, so a new status would touch all of them. Add the role as a new
   command and a set of ephemeral nodes appended last to `ControlState`, as `serves` and
   `replicas` were, so older snapshots still decode. The node states the role at join, before it
   can be chosen for anything.
2. **No vote.** `maintain::plan` never picks an ephemeral learner as a voter.
3. **No shards.** Add a predicate beside `ControlState::may_own` that refuses an ephemeral
   node. `may_own` stays a pure replica check, because it also validates assignments
   (`control.rs`, `assign`). Every path that picks a shard owner must ask the new
   predicate:
   - balancing: `may_take` and the target search in `raftor-balancing/src/lib.rs`;
   - the crash path: `crash.rs` lines 42 and 89, and `active_load`;
   - the leaving path;
   - `Replicate`.
   Today the crash and leaving paths count `Active` members themselves (`active_load`),
   so they need the same filter.
4. **Placement.** `prefer_local` may place on it, as on any active node at least as new as
   the owner. That places only grains that the ephemeral node's own callers activate, so
   the load follows the application's own calls. Those grains pay the ephemeral node's
   lifetime:
   - on a graceful leave, #171 migrates them;
   - on a crash, their calls wait about 10 s (section 3.5).
   An application that does not accept that cost must not use `prefer_local` grains from
   an ephemeral node. Whether `least_loaded` should also count it is a separate open
   decision (section 6): it would bring other nodes' grains to the ephemeral node.
5. **Join cost.** `Join`, `add_learner`, `Renew` and one `Serve` per interface. `Renew` stays:
   a host refuses granted calls until it sees its own renewal (`Placements::accept`). On a
   shard-less node it changes no Epoch. No Handoff follows.
6. **Graceful leave.** `Drain`, then `Leave` and Raft removal as soon as it holds no
   placed grain. With migration on drain (step 8) its grains move without the 5 s wait;
   without it they are retired and placed again after the wait, as today.
7. **Crash.** The leader declares it dead after `DEAD_AFTER`. It holds no shard, so nothing
   is reassigned. Its placed grains wait as today; the Lease ensures it stopped serving
   before the wait ends (ADR 0004 unchanged). Then the leader commits `Leave` for it and
   removes it from Raft, so dead ephemeral members do not pile up.
8. **Migration on drain (all nodes).** When a host turns `Leaving`, each owner moves the
   grains it placed there with the existing release protocol (`Node::migrate`, issue #128)
   instead of waiting. The release answer is the commit point, so no wait is needed for
   grains that move. This helps every graceful leave, not only ephemeral ones.

What this design does not change: Epoch fencing, the output gate, the Lease, and the
single-activation argument. An ephemeral node is a learner, so it holds a Lease like
every learner today. A variant that is not a Raft learner would have no Lease, so it could
not host placed grains safely without amending ADR 0004. This note does not propose it.

### 5.4 Conflicts with accepted ADRs

Each needs a dated amendment that the maintainer decides. None is proposed silently.

- **ADR 0010, 2026-12-06 (state machine as built):** "Members carry a status (active or
  dead), not a role." The design adds a role. Its argument is that a copy of voter or
  learner state could disagree with openraft. The ephemeral role is not that copy: it says
  which nodes may never vote or own, and openraft does not know it.
- **ADR 0010 (main text and 2026-12-06, voter maintenance):** "The leader keeps a
  configured voter count (3 or 5) by promoting learners." Ephemeral learners are excluded.
  A cluster with fewer stable nodes than `voters` then runs with fewer voters.
- **ADR 0010, 2026-12-06 (voter maintenance):** "A dead node stays dead and stays a learner,
  so it is replicated to if it comes back." The design removes dead ephemeral members.
- **ADR 0010 (main text, balancing, crash reassignment, leaving):** shards go to active
  nodes by count or load. Ephemeral nodes are excluded.
- **ADR 0015:** a replica set "names active nodes only". Ephemeral nodes must be excluded
  as replicas.
- **ADR 0003, 2026-12-07 (placement, wait):** the wait stays as the rule. Migration on drain
  (step 8) uses the existing migration amendment's commit point, so it only skips the wait
  for grains that the release protocol moved. The maintainer should confirm this reading.
- **ADR 0008 and ADR 0009 (equal grain type sets):** not touched by the design above. An
  ephemeral member registers every grain type. Hosting a subset, as Orleans allows, needs
  an amendment to both.

### 5.5 Verdict

Feasible. The core is small: a role that `maintain`, `may_own` and the shard movers obey,
and removal of dead ephemeral members. Migration on drain is a separate, useful change.
Each of the three is about one PR. All need ADR 0010 amended first.

## 6. Open decisions

1. Amend ADR 0010 to allow an ephemeral role, excluded from votes and from shard ownership?
2. Remove dead ephemeral members automatically? Or remove every dead member that holds
   nothing, which would also close the ROADMAP gap for stable nodes?
3. Should `least_loaded` place grains on ephemeral nodes? Recommended: no. A short-lived
   host is a poor target for grains that its callers did not create.
4. Allow ephemeral nodes to register only some grain types? This needs ADR 0008 and
   ADR 0009 amended, and placement that knows which node hosts which type.
5. Should an ephemeral node run a gateway? Nothing forbids it, but clients would lose their
   gateway at every scale-in.

## 7. Not checked

- The Orleans source, for how idle activations end on shutdown.
- Whether openraft adds and removes learners through a joint configuration.
- The leader's cost per learner, and how many learners one leader can carry.
- A test that a learner holds and loses the Lease like a voter.
