---
status: accepted
---

# Control plane: in-memory state machine, Raft log in fjall, automatic voters

The control-plane state machine (membership, the shard table, settings) is a plain struct in
memory; a snapshot serializes all of it (a few KB) and is installed in one piece. Only the Raft
log and its metadata are persisted, in fjall. RocksDB is retired: the existing
`raftor-rocksstore` serves as a reference until the fjall log store passes openraft's storage
test suite, and is then deleted.

Exactly one designated node bootstraps a cluster (StatefulSet ordinal 0, or `bootstrap = true`);
every other node finds seeds through a `Discovery` interface (static list or DNS, which covers
Kubernetes headless services), asks the leader to join as a learner, and retries rather than
forming a cluster of its own. A node generates its `NodeId` on first start and stores it in
its data directory; a fresh disk means a new node. The leader keeps a configured voter count
(3 or 5) by promoting learners and detects dead nodes from replication timeouts in v1 (foca
later). Shards are balanced by count, one Handoff at a time and rate-limited.

A graceful Handoff of shard S from node A to node B has two phases. The leader commits
`BeginHandoff(S, B)`; A stops accepting new requests for S and answers them with a "moving"
reply naming B, so senders retry after a short backoff; A drains running turns within the
cancellation grace period, commits and deactivates them, and confirms; the leader commits
`CompleteHandoff`, which carries the new epoch, and B activates grains lazily from storage.
When A is dead, the leader instead reassigns its shards directly with new epochs, and epoch
fencing protects against A if it was only cut off by a network partition. Buffering requests
during a Handoff may come later. A node receiving SIGTERM tells the leader it is leaving, has
all its shards handed off gracefully, leaves membership (after a replacement voter has been
promoted if it was a voter) and exits; shards still held when the termination grace period
runs out are reassigned through the crash path.

## Considered Options

- **Keep RocksDB.** Rejected: the control-plane state is tiny and rarely written, and RocksDB
  brings a C++ toolchain, slow builds and awkward cross-compilation. fjall is pure Rust and is
  also planned as the single-node dev grain-storage provider (ADR 0007).
- **A fixed voter list managed by operators.** Rejected for v1; a static list from Kubernetes
  can still feed discovery.

## Amendments

- 2026-12-04: Crash reassignment waits for the lease. The leader reassigns a dead or
  unreachable node's shards only after the lease period plus the drift bound have passed since
  that node's last acknowledged contact (ADR 0004, amended). Epoch fencing alone protects only
  stored, gated grains; the wait protects volatile and ungated grains.
- 2026-12-04: Safe bootstrap. Before the designated node bootstraps, it asks Discovery for
  peers. If any peer reports a cluster id, it joins that cluster as a new node instead. This
  stops ordinal 0 with a lost disk from founding a second cluster while its peers are up. If
  no peer answers, the node still bootstraps, so a partition at that moment can still split
  the cluster. Operators who need to rule that out disable automatic bootstrap and set it
  explicitly once.
- 2026-12-04: Corrected "fjall … is already used for dev grain storage"; fjall was not yet
  a dependency.
- 2026-12-04: RocksDB is retired. `raftor-rocksstore` no longer built under GCC 15
  (librocksdb-sys 0.16), and `raftor-raft-store`, ported from openraft's `log-fjall` example,
  passes openraft's storage test suite. Alternatives checked the same day: redb (on-disk
  format still changing in 5.0), sled (1.0 stalled in alpha), heed/LMDB (C dependency),
  raft-log (good fit, little adoption).
- 2026-12-04: Snapshot persistence. Because the state machine lives in memory and the log is
  purged after snapshots, the last snapshot is persisted in the same fjall database (its own
  keyspace, written with `PersistMode::SyncAll`) before the log is purged past it. Otherwise
  a restart after a purge would lose the control-plane state.
- 2026-12-06: State machine as built (`raftor_domain::control`). Members carry a status
  (active or dead), not a role: voters and learners are openraft's membership configuration,
  and a copy here could disagree with it. `Leave` removes a member once it neither owns nor
  receives a shard; draining before that comes with SIGTERM handling (ROADMAP step 5). A
  Handoff whose target died cannot complete; the leader resolves it with `Assign`, which
  also ends any Handoff. A rejected command changes nothing but the applied index, so every
  node rejects it the same way.
- 2026-12-06: `raftor-control` holds the Raft state machine, generic over openraft's type
  configuration, so production and the seeded simulation share it. Other features read
  committed state through `raftor_domain::control::ControlView`, because the tier rules
  keep feature crates apart. The crate does not own a network: openraft's
  `RaftNetworkFactory` is the seam, the turmoil network lives in `tests/sim`, and the
  in-memory transport arrives with multi-node routing (ROADMAP step 4). Snapshots are
  postcard in memory; persisting them next to the log is still open (see the amendment
  above).
- 2026-12-06: Bootstrap and join as built. `raftor-membership` drives startup through
  `raftor_domain::control::ControlNode`, which `raftor-control` implements over openraft
  (`RaftControlNode`), and through a `PeerClient` that asks peers for their Cluster Id and
  to admit the node. A node first applies its committed log; if the control state then
  lists it, it is a member and does nothing. Otherwise it joins through the first peer that
  reports a Cluster Id and admits it; a follower answers with the leader's address, and
  the node asks the leader. The leader commits `Join`, then adds the node as a learner.
  Both steps are idempotent, so a node that crashed before its `Join` or `Bootstrap` was
  applied asks again and completes them.
  Only the designated node founds a cluster, as its only voter, and only if no peer
  reports one; every other node retries with backoff (100 ms doubling to 5 s), forever.
  Raft nodes carry their address (`BasicNode`), so a joined node is reachable without a
  fixed host list.
- 2026-12-06: Voter maintenance and dead-node detection as built (`raftor_membership::maintain`).
  Every node runs it once it is a member; it acts only while its node leads, every 500 ms. A member that has not
  acknowledged the leader for 5 s (from openraft's heartbeat metrics, or counted from when
  the leader first saw it) is declared dead with `Dead`. The voters are then the leader,
  the other responsive voters, and responsive learners that have acknowledged this leader,
  by id, up to `Settings::voters` and always odd, set with one membership change that keeps
  the rest as learners. A leader the control state does not list as active leaves the
  voters alone. The decision is the pure function `plan`. A dead node stays dead and stays
  a learner, so it is replicated to if it comes back (ROADMAP, Known gaps).
- 2026-12-06: Snapshot persistence as built. `raftor_raft_store::SnapshotStore` holds the
  last snapshot in the `snapshot` keyspace of the log's database.
  `ControlStateMachine::with_store` saves every snapshot it builds or installs there, synced,
  before reporting it, and starts from the saved one, so openraft replays only the log after
  it. The bytes are the state machine's: a format byte, then postcard of the snapshot's meta
  and data. The simulation snapshots every 20 entries and keeps no log behind the snapshot;
  without the store, its restarts fail.
- 2026-12-06: Graceful Handoff as built (`raftor-handoff`, routing, activation).
  - **Owner:** once `BeginHandoff(S, B)` is applied, the owner answers requests for S with
    `Response::Moving { to: B }` and counts S as remote, so its own callers wait too.
    Activations of S's grains run what is queued and then deactivate
    (`Host::retire_moved`, run on every table change).
  - **Senders:** a "moving" answer, or their own table showing S moving, makes them wait for
    their next table and try again, within the call's deadline. This does not use up the
    one retry of a stale route.
  - **Leader:** the owner sends no confirmation. Instead, the leader commits
    `CompleteHandoff` once S has been moving for a drain period that covers the owner's
    cancellation grace period (`complete_handoffs`). A turn still running on A after that is
    fenced by Epoch.
  - **Epoch fencing:** an activation writes under the Epoch its shard had when the
    activation loaded (`Remote::epoch`), not the Epoch at commit time. A node whose table is
    out of date therefore cannot write over the new owner's records, even after reloading
    them.
- 2026-12-06: Crash reassignment as built (`raftor_handoff::run`).
  - The leader gives every shard of a dead node a new owner with `Assign`, under a new
    Epoch.
  - A shard moving to an active node goes to that node. Any other shard goes to the active
    node that owns the fewest shards.
  - A Handoff whose target died goes back to its owner, also with `Assign`.
  - The wait for the lease (amendment of 2026-12-04) is the dead-node declaration.
    `maintain` declares a node dead only after `DEAD_AFTER` of silence. `DEAD_AFTER` is
    5 s: the lease period plus the drift bound.
  - A follower still in the joint configuration that added the other voters needs the
    founder for a quorum. If the founder crashes then, no leader can be elected. This is
    how Raft's joint consensus works; the simulation found it.
- 2026-12-06: Balancing as built (`raftor_balancing::run`).
  - While its node leads, it checks every `pace` for a move. A move takes the last shard
    of the active node owning the most and begins its Handoff to the active node owning
    the fewest.
  - It starts nothing while any Handoff is in flight. That is the one-at-a-time rule, and
    together with `pace` the rate limit.
  - It stops once the counts differ by at most one. Ties go to the lower node id.
  - It moves nothing while a dead node still owns shards: the crash path goes first.
- 2026-12-06: Graceful leave as built (`raftor_membership::leave`).
  - The leaving node asks the leader, through itself or the leader it names, to commit
    `Drain`. The node is then `Leaving`: it serves what it owns, but receives no shards
    and holds no vote.
  - The leader begins a Handoff of each of its shards at once, each to the active node
    owning the fewest (`raftor-handoff`). Balancing waits meanwhile.
  - `maintain` drops its vote at once. A leaving leader hands its vote on and steps down.
  - The node exits once its own table shows no shard it owns or receives. The leader then
    commits `Leave` and removes it from the Raft group.
  - A node that does not finish within its limit exits anyway. It falls silent, is
    declared dead, and the crash path takes what it still holds.
- 2026-12-07: `Server` runs balancing (issue #104). Every server node runs
  `raftor_balancing::run` with a 5-second pace, which acts only while the node leads. A
  node that joins a running cluster now receives Shards. Before this, only the crash
  path and graceful leaves moved Shards outside tests.
- 2026-12-07: Balancing by load (issue #122). Each activation counts the calls queued
  for it. Every pace the leader asks each active member for them (cluster RPC `Load`,
  members only), summed per Shard with the calls of its busiest grain, and the asking
  resets them. It then makes at most one move: split the busiest Shard whose calls,
  apart from its busiest grain's, exceed 25 000 per pace (one hot grain stays in one
  half, so it never splits a Shard alone); else, when the most and least loaded nodes
  differ by more than a fifth of the mean node load, hand off the busiest Shard of the
  former whose calls are below the difference; else, below 100 calls in the cluster,
  even out Shard counts as before. Node capacity is not weighed yet: every node counts
  as equal. A Shard whose calls are mostly one grain's never splits, and no move can
  spread that grain: only grain placement could (#127). The busiest grain is taken per
  member and merged by maximum, so around a Handoff its share may read low for one
  pace. Load is not replicated: a new leader starts from
  whatever the members counted since they were last asked.
- 2026-12-08: Ephemeral members (issue #169; research report
  `docs/research/ephemeral-nodes.md`, section 5.4). The maintainer decided as follows.
  - **A role.** This amends "Members carry a status (active or dead), not a role" of
    2026-12-06. A node may join as an ephemeral member (`Command::JoinEphemeral`, through
    the `JoinEphemeral` membership RPC, `RAFTOR_EPHEMERAL=true`). Join and role are one
    log entry, so no table shows it as an ordinary member. Its status stays `Active`. The
    set of ephemeral members is the control state's last field (snapshot format 6). The
    role is not a copy of openraft's voter or learner state, which the 2026-12-06 text
    guards against: it says which nodes may never vote or own, and openraft does not
    know it.
  - **No vote.** Voter maintenance never promotes an ephemeral learner. This amends "the
    leader keeps a configured voter count by promoting learners": a cluster with fewer
    stable nodes than `voters` runs with fewer voters, an odd number as before.
  - **No shards.** Balancing, crash reassignment and the leaving path give shards only
    to members that take them (`ControlState::takes_shards`), and the state machine
    refuses `Assign`, `BeginHandoff` and `Replicate` that name an ephemeral member.
  - **Placement.** `prefer_local` may place grains on it, as on any active member at
    least as new as the owner. `least_loaded` never does: a short-lived host is a poor
    target for grains its callers did not create.
  - **Grain types.** An ephemeral member registers every grain type, as any member
    (ADRs 0008 and 0009 unchanged).
  - **Left out here:** removing dead ephemeral members (issue #170) and migrating placed
    grains off a draining host (issue #171).
- 2026-12-08: Dead ephemeral members are removed (issue #170). This amends "a dead node
  stays dead and stays a learner" of 2026-12-06 for ephemeral members only; a dead
  stable member still stays, so it is replicated to if it comes back. A short-lived node
  gets a new id at most starts, so each crash would otherwise leave a member and a
  learner behind for good. The leader removes a dead ephemeral member that holds no
  shard and no vote as it removes a leaving one: it commits `Leave`, then removes the
  node from Raft. It also removes any learner the control state no longer lists, whose
  removal failed after its `Leave` committed. Placement is unaffected: an owner waits
  as long for a host that was removed as for one that is dead, since neither is active.
- 2026-12-09: The leader counts a Handoff's drain period per shard and Epoch. A completed
  Handoff gives the shard a new Epoch, so a Handoff begun right after it, as a leaving
  target hands the shard on, waits the full drain period again instead of inheriting the
  count of the first one.
- 2026-12-09: The crash path gives a dead owner's moving shard to the Handoff's target
  only if that target is active. A leaving target counts as alive but takes no shard, and
  `Assign` refuses it, so the shard goes to the active node owning the fewest instead.
- 2026-12-09: Membership hardened after an audit.
  - **Bootstrap.** This amends "If no peer answers, the node still bootstraps" of
    2026-12-04. The designated node founds only in a round where Discovery answered and
    every peer it listed answered that it has no cluster. A failed lookup or a peer that
    does not answer (DNS or TLS trouble) means another round, since that peer may run the
    cluster. A single node with no peers still founds. A listed peer that never answers
    blocks founding until it does or Discovery stops listing it.
  - **Dead is final, and dead members go.** This amends "A dead node stays dead and stays
    a learner, so it is replicated to if it comes back" of 2026-12-06 and "a dead stable
    member still stays" of 2026-12-08. A node whose control state lists it dead refuses to
    start (`is_member` fails: wipe the data directory to rejoin as a new node), and its
    `announce` stops. The leader refuses `Join` for a dead node, and `Renew` for a dead or
    unlisted one, before proposing, so a retrying zombie appends nothing to the log. The
    leader removes every dead member that holds no shard and no vote, ephemeral or not, as
    it removes a leaving one. Known gap: a node silent while it was declared dead does not
    hold that entry, so it starts. Before its removal it learns it as a learner and its
    `announce` stops; after it, it never learns, and its `announce` asks for a `Renew` the
    leader refuses, every 5 s, until an operator wipes it.
  - **Replicas stay members.** `Leave` is refused with `HoldsShard` while any replica set
    names the node, and the leader does not remove such a node, leaving or dead: a
    replica set is given once (ADR 0015), so one naming a removed node could never be
    repaired. A leaving replica still exits once it owns and receives nothing; it stays
    listed as leaving, and a learner, until replica sets can change.
  - **Members without a learner.** The leader admits a node with `Join`, then adds its
    learner. If it falls between the two and the joiner vanishes, the member was never
    tracked. `maintain` now counts an alive member that is no voter, learner or leader as
    silent from when it first sees it, and declares it dead after 5 s like any other.
