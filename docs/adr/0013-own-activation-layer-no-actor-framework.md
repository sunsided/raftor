---
status: accepted
---

# Own the activation layer; depend on no actor framework

Raftor implements its activation layer directly on tokio, through the `Runtime` interface
(ADR 0012). It uses the activation arena and task-on-demand scheduling described in
[`orleans-to-rust.md` §4.4](../research/orleans-to-rust.md). No actor crate is a dependency.
API ideas are borrowed freely:

- mailbox priority lanes from ractor;
- registration ergonomics and a console from kameo;
- entity sharding from coerce.

Evaluated on 2026-12-04 (versions and activity from crates.io and GitHub):

| Crate | State | Why not |
|---|---|---|
| actix 0.13.6 | Maintenance only (bug fixes, MSRV bumps) | `!Send` actors pinned to single-threaded Arbiter threads that turmoil cannot drive. No per-key registry (`Registry` holds one per type). No shared turns (`&mut self` handlers only). Replies leave on return, so no output gate. actix-raft has been dead since 2020, and the `actix-remote` crate name now belongs to an unrelated project. |
| ractor 0.16 + ractor_cluster | Active | Erlang-style supervision and remote actors, but no virtual actors or sharding. Its mailbox would sit underneath our turn scheduler instead of being it. |
| kameo 0.22 | Active, small maintainer base | No virtual actors. Its remote layer is libp2p, which has its own discovery that clashes with the Raft shard table, and turmoil cannot simulate it. |
| coerce 0.8 | Dormant since 2024 | The only crate with entity sharding and persistence; read it as a design reference. |
| xactor, bastion, riker | Dead since 2020–2022 | Own executors (bastion, riker) |
| stakker | Active, one maintainer | Single-threaded, runs on the host's event loop; the shape is far from async handlers |

## Considered Options

- **Extend actix.** Rejected. We would write the identity registry, idle deactivation, shared
  and parallel turns, the output gate and the whole remote layer ourselves, while working
  against `!Send` and Arbiter threading. What actix contributes, a mailbox and a `Handler`
  trait, is a few hundred lines on tokio.
- **Use ractor or kameo as the local actor layer.** Rejected for v1. The things that make
  Raftor different (turn kinds, staged state, the output gate, epoch fencing, poisoning) all
  live in the scheduler, which such a layer would hide. Worth revisiting only if supervision
  trees are ever needed outside grains.

## Consequences

- Raftor owns the mailbox and scheduler code. ADR 0012 asks for shuttle or loom checks on
  exactly that code.
- ADR 0001's "Actix-style" wording was misleading and is amended.

## Amendments

- 2026-12-06: No system lane in the mailbox yet. Its planned contents have no messages to
  carry in single-node v1: deactivation only removes activations that are quiet (no turn
  running or queued), and cancellation travels on each call's `CancellationToken` (ADR
  0006), not through the queue. The lane comes with Graceful Handoff (ROADMAP step 5),
  the first feature that must deactivate a busy activation ahead of its queued calls.
