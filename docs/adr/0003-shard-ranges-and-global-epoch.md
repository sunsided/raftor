---
status: accepted
---

# Shards are hash ranges; the epoch is the Raft log index of the assignment

A shard is a contiguous range of the 64-bit hash space of Grain Ids. A cluster starts with
256 equal ranges. An admin command splits a shard in half in place: both halves stay on the
same Shard Owner, and moving one of them is a separate Handoff. Shards are never merged in v1;
automatic, load-driven splitting comes later. A shard's epoch is the Raft log index of the
command that last assigned it, so epochs increase across the whole cluster and a split
shard's halves always carry a higher epoch than their parent. Grain State and reminders are
keyed by Grain Id, never by shard, so splits and Handoffs never move data.

## Considered Options

- **`hash mod 2^k`, doubling to split.** Rejected: every shard has to split at the same time.
- **A fixed shard count that never changes** (Akka, Restate). Rejected: we want to split hot
  shards without rehashing the cluster.
- **A counter per shard as the epoch.** Rejected: epochs of a parent and its halves could not
  be compared, which breaks the storage rule below.

## Consequences

- Storage applies one rule: reject a write when `stored.epoch > writer.epoch`.
- The shard hash must be stable and identical on every node (a fixed-seed hash such as
  xxh3), unlike randomized hashers used for local maps.

## Amendments

- 2026-12-04: A split does not disturb running activations. They stay on the same owner
  and adopt the halves' new epoch for their next write. That write passes the storage rule,
  because the stored epoch is the parent's, which is lower. Requests still carrying the parent
  epoch are rejected with the newer table version, as for any stale epoch.
- 2026-12-04: The shard hash is xxh3-64 with seed 0, chosen now, because changing it later
  remaps every grain.
- 2026-12-06: The hash input is the grain type id as four big-endian bytes followed by the
  Grain Key's canonical bytes (`GrainId::shard_hash`). A regression test pins two values,
  checked against an independent xxh3 implementation.
- 2026-12-06: Epoch-checked requests. A request carries its shard, Epoch and the sender's
  table version. The receiver first waits, within the call's remaining time, until it has
  applied the sender's table version, then runs the request only if it owns the shard under
  that Epoch. Otherwise it answers `Stale` with its own table version; the sender waits
  until it has applied that version and sends once more along the route it then reads. A
  second `Stale` fails the call with `CallError::Unavailable`, so a request reaches at most
  two nodes and the rejection never reaches the caller as an error of its own. A one-way
  message is checked the same way, but the receiver does not wait for a newer table.
- 2026-12-07: Placement (issue #127). A grain type may be `prefer_local`: it activates
  on the node of the call that activates it, not necessarily on the Shard Owner. The
  rules:
  - **Directory.** The owner keeps an in-memory directory of where each such grain
    runs. A call goes to the owner, which runs the grain itself or answers `Placed` with
    the node that runs it. The caller then sends the call to that node, marked as
    granted, under the same route.
  - **Grant.** A node runs a placed grain only while three things hold: the shard keeps
    the Epoch the grant was made under, the shard is not moving, and the node itself is
    active. Otherwise the node retires the activation.
  - **Lost directory.** The directory is neither transferred on Handoff nor rebuilt
    after a crash. Every event that loses it gives the shard a new Epoch, which voids
    every grant made under the old one: a Handoff, a crash reassignment, and a restart
    of the owner. At every start the owner commits `Command::Renew` with a random
    incarnation, which gives each of its shards a new Epoch. It places nothing until
    the control state lists that incarnation.
  - **Wait.** A node that has not yet applied a new Epoch may still run the grain under
    its old grant. So the owner places a grain only once the lease plus its drift
    (5 s) has passed since it applied the shard's current Epoch. Likewise it moves a
    grain off a host that stopped being active only once the same time has passed
    since it applied that. It notes both on every table change, not at the next call. By then, a host that missed the change has lost its lease
    and fenced itself. Like the Handoff drain, this assumes that a node holding its
    lease applies the log promptly.
  - **Version.** The owner places a grain near its caller only if the caller is active
    and at least as new as the owner (issue #123). Otherwise it keeps the grain itself.
  - **Cost.** Every Epoch change makes a placed grain wait up to 5 s, including after a
    completed Handoff, where it is not needed. Skipping the wait in that case is a
    follow-up.
  - **Not done.** Resource-aware placement, transfer of the directory on Handoff, a
    rebuild after a crash, and sender-side caching of placements with invalidations
    piggy-backed on replies. Without that cache, every call from a node that does not
    host the grain takes two hops: to the owner, then to the host.
  - **Split.** Unlike activations on their owner (2026-12-04), a split retires placed
    activations: their grants carry the parent's Epoch. The next call places them again.
- 2026-12-07: Correction to the placement amendment above. `Command::Renew` skips a shard
  that is being handed off. No grant holds for a shard while it moves, and its Handoff
  ends with a new Epoch, so it needs no renewal.
