---
status: accepted
---

# Staged state, poisoning, and cancellation

State changes made during a turn through `ctx.state_mut()` are staged and committed once, as a
single conditional write, when the turn ends. A turn may call `ctx.persist().await` to commit
earlier; that commit point also releases the messages held so far by the output gate.

An activation is **poisoned** when its turn panics, its commit fails, or its exclusive turn is
force-cancelled. Poisoning discards staged writes and held messages and drops the activation;
the next call reloads it from storage. A grain that fails repeatedly while activating is
quarantined. A method returning `Err` is an ordinary reply and does not poison.

Cancellation follows the turn kind. Shared turns are dropped as soon as their deadline passes
or the caller cancels. Exclusive turns receive a cooperative `CancellationToken`. If they are
still running a grace period after their deadline (default 5 s, configurable per grain type),
they are dropped and the activation is poisoned. Calls already sent from inside a dropped turn
are not recalled; that is the caller's concern (idempotency).

## Considered Options

- **Explicit writes only** (Orleans `WriteStateAsync`). Rejected as the default: forgetting a
  write loses data silently, and writes in one turn cannot be merged.
- **Never cancelling running turns** (Orleans). Rejected: a stuck exclusive turn would block
  its grain indefinitely.
- **Hard-cancelling any turn at once.** Rejected: dropping an exclusive turn at an `.await`
  leaves in-memory state that no correct execution could produce.

## Amendments

- 2026-12-04: Only exclusive turns can stage state (ADR 0005, amended). The quarantine
  threshold (consecutive activation failures, back-off) is defined with the single-node
  runtime (ROADMAP step 1).
- 2026-12-06: Quarantine as built in step 1. An activation fails when its state cannot be
  read or decoded, or when its `#[activate]` hook returns `Err`, panics, or cannot commit.
  Calls queued on a failed activation get `CallError::Poisoned`. After 3 consecutive
  failures the grain is quarantined for 1 s, doubling with each further failure up to 5 min.
  Calls during a quarantine fail at once with `CallError::Quarantined` (ADR 0008). One
  successful activation clears the count. Cancellation (the cooperative token and the
  grace period) is not built yet.
- 2026-12-06: Cancellation as built. Every call gets a deadline `Config::call_timeout`
  (default 30 s, as Orleans' response timeout) after it is made, and a `CancellationToken`
  that fires at the deadline or when the caller drops the call's future. The caller then
  gets `CallError::Timeout`. A call that ends before its turn starts is dropped from the
  queue; it neither runs nor activates the grain. Shared turns are dropped when the token
  fires. Exclusive turns see the token through
  `ctx.cancellation()` and are dropped and poisoned `Config::cancel_grace` (default 5 s)
  later. The grace period is per host, not yet per grain type. The commit at the end of a
  turn is never dropped. Timer turns and the activation hook have no deadline.
  `CallError::Cancelled` stays unused: a caller that cancels by dropping its future
  receives no reply; the variant is for callers on other nodes.
- 2026-12-09: A grain's failure count is forgotten once it is not quarantined and its last
  activation failure lies at least `Config::idle_timeout` back; the idle sweep drops it, so
  grains that failed once leave no record behind forever.
