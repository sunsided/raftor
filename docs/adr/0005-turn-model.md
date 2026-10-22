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
