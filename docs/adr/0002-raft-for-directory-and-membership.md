---
status: accepted
---

# Raft holds membership, shard ownership and epochs, not grains or grain state

We run a single openraft group per cluster. Its state machine holds cluster membership and a
table of shards mapping each shard to its owning node and an epoch that increases on every
ownership change (shard ranges and epochs: ADR 0003). A grain's shard is computed locally from its Grain Id, so Raft is
written only on topology changes and rebalancing, never per activation. Every grain state
write is conditional on the shard epoch, and a grain's outgoing effects are held until that
write commits. Together these give a strict single-activation guarantee for the state and visible
effects of stored, gated grains, which Orleans' default eventually consistent directory does
not; volatile and ungated grains rely on the node lease (ADR 0004). Grain state is
stored through a pluggable storage interface, as in Orleans, and is not replicated through
the metadata group.

## Considered Options

- **Raft entry per grain (a replicated grain directory).** Rejected: the Raft log would grow
  with every activation. Restate, Akka, Service Fabric and Temporal all assign shards instead.
- **Raft only for leader election, routing as soft state** (Dapr placement). Rejected: without
  a durable epoch there is no fencing, and stale nodes can double-activate.
- **Raft groups per shard replicating grain state** (Service Fabric, TiKV, Restate-style).
  Deferred, not rejected: a later storage tier, built on openraft-multi.
- **One Raft group replicating every grain message.** Rejected: every call becomes a
  consensus write.

## Consequences

- A deposed owner may still compute until it learns of the new epoch; fencing ensures it
  cannot commit or emit. Effects that bypass the runtime (raw network calls from grain code)
  are not protected.
- Grain storage must be reachable from whichever node owns the shard; node-local storage is
  for development only.
- The existing `RocksRequest::Set { key, value }` state machine is a placeholder; it will be
  replaced by membership and shard-table commands.
- Research and alternatives: [`docs/research/orleans-to-rust.md`](../research/orleans-to-rust.md).

## Amendments

- 2026-12-04: The single-activation claim is scoped to stored, gated grains, matching
  ADR 0004. Orleans 9 reached a similar design (see
  [`orleans-history-and-licensing.md`](../research/orleans-history-and-licensing.md)).
