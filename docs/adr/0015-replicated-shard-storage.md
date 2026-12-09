---
status: accepted
---

# Replicated shard storage: a Raft group per replicated shard

A grain type may keep its records in a **replicated tier** instead of external storage
(issue #130). Each replicated shard has a Raft group of its own on a fixed, odd set of
**replicas**. The group's log is the records' source of truth. Its state machine holds
the shard's grain records, with snapshots. A record write commits when a majority of
replicas holds it. A replica that becomes owner serves the records it already applied,
with no reload from external storage. That makes failover warm.

## Decisions

- **The control plane chooses the owner; the group follows it.** The shard table still
  names one owner per shard, and only the owner writes. Groups run with automatic
  elections off: the owner triggers an election in its group when it takes the shard, so
  a group election never picks an owner on its own.
- **Replicas are part of the control state.** `Command::Replicate { shard, replicas }`
  gives a shard its replica set once. The set is odd, holds the owner, and names active
  nodes only. It is refused while the shard moves. From then on:
  - the shard goes only to a replica. `Assign` and `BeginHandoff` to another node are
    refused, and the crash path, the leaving path and the balancer choose among live
    replicas only. With no replica alive, the shard waits for one;
  - the shard is not split, since its group holds the records of the whole range.
- **Groups are lazy.** A shard has no group, and costs nothing, until a grain of a
  replicated type in it is first written. With elections and heartbeats off, an idle
  group sends nothing. A cluster of 256 shards runs at most 256 groups per node.
- **Fencing as for every provider (ADR 0007).** Each log entry carries the writer's
  Epoch and the expected etag. The state machine applies the same rules as the other
  providers, deterministically on every replica: a stale Epoch or etag is a conflict
  result, not an error.
- **A read needs a current replica.** A read fails with `Unavailable` unless this node is
  a replica, leads the group, and has applied a barrier under its Epoch. Otherwise a
  non-replica owner would read nothing, start the grain from its default state, and
  overwrite the records.
- **A grain type picks the tier by configuration.** A composite storage dispatches on
  the grain type. The activation layer does not change.

## Out of scope for now

- Replacing a dead or leaving replica. The set is fixed. A shard whose replicas are all
  dead waits until one returns.
- Splitting a replicated shard.
- Choosing replicas automatically. Whoever proposes `Replicate` picks the set.

## Consequences

- Rolling out needs every node on a build that decodes `Command::Replicate`; until then
  nobody proposes it (ADR 0008).
- Snapshots of the control state move to format 4, which adds the replica sets. Formats
  3, 2 and 1 still load.
- A replicated shard can stay out of balance when its replicas are few or busy, because
  it can move only among them.

## Amendments

- 2026-12-07: Group behaviour under openraft 0.10.2, from a spike. The spike ran three
  nodes in the turmoil simulation with `enable_elect` and `enable_heartbeat` off. Its
  results:
  - `Raft::initialize` campaigns by itself, so the node that initializes leads at once.
    Only the owner initializes a group. In the spike only node 1 called `initialize`:
    nodes 2 and 3 started empty, accepted its appends (the writes needed their votes for
    a quorum), and node 2 later led with every committed write.
  - A node that led before a restart campaigns again at start unless
    `enable_leader_restore` is `Some(false)`. Groups set it, so a returning old owner
    stays a follower.
  - Failover works. With the owner cut off, a replica named owner won the first
    `trigger().elect(false)`, with two of three votes, and its read barrier passed. It
    needed no wait, since an idle group's followers hold no lease from the old leader.
  - The cut-off old owner, still leader in its own term, could neither write nor pass a
    read barrier: a write fails with `LeaseExpired`, and both `ReadIndex` and
    `LeaseRead` fail without a quorum.
  - An idle group sent no Raft RPCs in 10 s.
  - A write is accepted only under a valid leader lease. With heartbeats off, the lease
    runs out while the group idles, and the next write fails with `LeaseExpired`. The
    group host therefore passes a `ReadIndex` barrier before writing after an idle
    spell. The barrier refreshes the lease, and the read rule above needs it anyway.
- 2026-12-07: An owner whose log is behind, from a second spike. Steps: node 2 was cut
  off while node 1 committed a write with node 3; node 1 crashed; the links healed. Node
  2, named owner, then ran `trigger().elect(false)` 20 times and never won: node 3 refuses
  its vote to a candidate with a shorter log, and never campaigns itself. The failover
  above needed no wait only because the new owner's log was complete. The behind case is
  common: after a crash under load, the followers rarely hold the same tail. Hence:
  - The owner retries its election until it leads or stops being owner, without a limit.
    Any of its elections may win, also while a Helper campaigns: Raft grants the votes
    only to a log that holds every committed entry, so a win is always safe, and the
    Helper's own election then fails harmlessly.
  - When the owner has not won within one election timeout, it asks the other Replicas
    to campaign for it, and waits one more election timeout before it campaigns again. A
    Replica campaigns, as a Helper, only for a node its control state names as the
    owner.
  - A Helper that wins replicates its log to the owner, and the owner's next election
    wins. In the spike: node 3 won at its first attempt, node 2 caught up from its
    appends, and node 2's next `elect` won in a new term; node 3 stepped down. No
    leadership transfer is needed. openraft's `transfer_leader` would need a network RPC
    of its own.
  - A Helper never serves. This adds a condition to the read rule above: a read, and
    now also a write, needs this node to be the shard's owner in the control state, as
    well as a replica that leads the group past a barrier.
  - An owner with an empty log initializes the group only when a majority of its
    Replicas, itself included, answer that they hold no log and no vote of the group. A
    Replica that does not answer counts as holding one. A committed entry is on a
    majority, and two majorities of an odd set share a node, so then no entry was ever
    committed. A Replica whose log was purged behind a snapshot still holds its last log
    id, so it answers that it holds a log. Otherwise the owner asks for a Helper as above.
    Initializing next to an existing log would start a second history at index 0.
- 2026-12-07: Wiring into a server (issue #130).
  - `NodeBuilder::replicate::<G>()` marks a grain type as replicated. `Server::start` then
    opens the node's groups in a fjall database of their own, `replicas/` under the data
    directory. A composite storage sends the replicated types' records to the groups and
    every other type's to the storage set. A replicated type never falls back to the
    other storage: on a shard without a replica set its calls fail as unavailable.
  - `Server::replicate` proposes `Command::Replicate` on the control plane's leader.
  - Groups talk over cluster traffic with RPC code 11, on connections of their own, so a
    group's snapshot never holds up the control plane's appends. The sender is the node
    the handshake proved, never a field of the request.
  - Every read, write and clear fails as unavailable after a limit, 10 s by default:
    nothing in the activation layer bounds a storage call.
  - The read barrier is openraft's `ReadIndex`, not one "under its Epoch". The Epoch
    fences each record through the conditional write rule, as with every provider.
  - A group's snapshot holds every record of its shard and travels in one frame, so a
    replicated shard's records must fit in 16 MiB. A larger shard fails to catch up a
    replica that needs a snapshot.
- 2026-12-07: Two bounds found in review (issue #130). An append carries at most 64
  entries, since each holds a whole record and the append travels in one frame. The
  owner waits at most one election timeout for each replica's answer to a probe or a
  campaign request, so a silent replica cannot use up the owner's whole time limit.
- 2026-12-08: A replica set names active members that take shards: never an ephemeral
  member (ADR 0010, amendment of the same day, issue #169). `Replicate` refuses one.
- 2026-12-09: A replica stays a member. `Leave` is refused with `HoldsShard` while a
  replica set names the node, and the leader removes no such node, leaving or dead, so a
  set never names a node the control state forgot. A leaving replica still exits once it
  owns and receives nothing (ADR 0010, amendment of the same day).
