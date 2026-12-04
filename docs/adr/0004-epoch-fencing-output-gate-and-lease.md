---
status: accepted
---

# Single activation: epoch-fenced writes, an output gate, and a node lease

For a given epoch, only that epoch's Shard Owner can commit Grain State or release visible
effects for the grains in its shard. Three mechanisms provide this:

1. Every state write is conditional on `(epoch, version)` (see ADR 0003 for the epoch rule).
2. An **output gate** is on by default for grain types with persistent state. Replies and
   one-way messages of a turn that changed state are held until that turn's commit succeeds.
   A failed commit turns them into errors and poisons the activation. A grain type can opt
   out with `#[grain(unconfirmed)]`.
3. Every node holds a **lease** renewed by contact with the Raft leader. A node that hears
   nothing for the lease period stops serving all its shards and deactivates everything.

Stored, gated grains are safe regardless of timing: a node that lost its shard may compute,
but it can neither commit nor emit. Volatile grains and grains that opted out of the gate
have no storage write to fence, so for them single activation holds only through the lease,
which assumes bounded clock drift and bounded pauses. The documentation must say so.

## Considered Options

- **Gossip or hash-ring ownership without fencing** (Proto.Actor, Horde, classic Dapr):
  duplicates during partitions, as their docs admit.
- **Leases alone** (Akka shard lease): unsafe under long pauses without a fencing token.
- **Explicit writes without a gate** (Orleans): correct only if every grain remembers to
  persist before replying.

## Consequences

- A call that needs an answer and is made mid-turn must be sent immediately; the gate only
  holds replies and one-way messages (the same limit as Cloudflare Durable Objects).
- Every state-changing call waits for one storage commit before its reply is released.

## Amendments

- 2026-12-04: Lease timing. Let `L` be the lease period and `D` an upper bound on clock-rate
  drift and process pause. A node stops serving when `L` has passed since its last
  acknowledged contact with the leader. The leader reassigns a dead or unreachable node's
  shards only after `L + D` have passed since that node's last acknowledged contact (ADR 0010).
  `L` must exceed the Raft election timeout, so that a leader change does not expire leases.
  Default values are decided with leases (ROADMAP step 4), before Handoff.
- 2026-12-04: `docs/research/orleans-to-rust.md` §4.2 said the gate also holds outgoing calls.
  This ADR is authoritative: calls made mid-turn are sent immediately.
