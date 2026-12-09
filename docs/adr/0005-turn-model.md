---
status: accepted
---

# Turn model: receiver type decides exclusive or shared; no reentrancy

A grain method taking `&mut self` runs as an Exclusive Turn; one taking `&self` runs as a
Shared Turn. By default shared turns interleave on the activation's single task, so grain
types need only `Send`. A grain type marked `#[grain(parallel)]` must be `Sync`. Its shared
turns run as separate tasks holding clones of an `Arc` of the grain, and an exclusive turn
waits until it can take `&mut` through `Arc::get_mut`.

There is no reentrancy into exclusive turns. An exclusive turn holds `&mut self` across every
`.await`, so a call cycle back into that activation could not run soundly. A request whose
call chain (carried in the message header) reaches an activation that is busy with an
exclusive turn fails immediately with `CallError::Deadlock`. A shared call may enter an
activation that is in a shared turn.

## Considered Options

- **Orleans-style attributes** (`[ReadOnly]`, `[AlwaysInterleave]`, call-chain reentrancy).
  Rejected: the borrow checker already expresses the difference, and reentrancy into
  `&mut self` would need `unsafe`.
- **Waiting for the call timeout on cycles** (Orleans). Rejected: a cycle is a bug and should
  surface immediately.

## Consequences

- Code that needs a callback during an exclusive turn has to be restructured: send a
  one-way message, or finish the turn and continue in the next message.

## Amendments

- 2026-12-04: Writer preference. Once an exclusive turn is queued, an activation admits no
  new shared turns until it has run. Without this, a steady stream of shared turns could
  starve an exclusive turn waiting for `Arc::get_mut` in parallel grains, and could do the
  same on the single task in default grains.
- 2026-12-04: State access follows the turn kind. A shared turn's context offers only
  `ctx.state()`; `ctx.state_mut()` (ADR 0006) exists only on the exclusive turn's context. The
  two are distinct types, so the compiler enforces this.
- 2026-12-04: Grain timers run as exclusive turns and never overlap other turns of the
  activation (Orleans 8 made non-interleaving timers the default for the same reason). A
  timer can be declared shared explicitly.
- 2026-12-06: Grain types must be `Sync` as well as `Send`, including default (non-parallel)
  grains. A shared turn's future holds `&Self` across `.await`, and that future is polled by
  the activation's task, which tokio may move between threads, so `&Self: Send` is needed,
  which means `Self: Sync`. Interleaving on one task without `Sync` would need a `!Send`
  local task per activation. `#[grain(parallel)]` therefore differs only in running shared
  turns as separate tasks. Exclusion is enforced by the activation task (it starts no other
  turn while an exclusive one runs) and by `Arc::get_mut`. The `TurnGate` in `raftor-domain`
  also tells the deadlock check what is running.
- 2026-12-09: Mailboxes are bounded. Once `Config::mailbox_capacity` (default 10 000) turns
  wait in an activation's queue, a new call, one-way message or reminder firing fails at once
  with `CallError::Unavailable`; one-way messages have no deadline, so a sender faster than
  the grain would otherwise grow the queue without bound. Timer ticks are exempt: at most one
  tick of each timer waits. A timer unregistered and registered again under the same
  name ends the old registration's loop at its next wake; registering a name that is still
  registered does nothing, and while an activation is being released its timers skip their ticks
  rather than stop, so a called-off release keeps them.
