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
