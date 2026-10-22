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
