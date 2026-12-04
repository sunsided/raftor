---
status: accepted
---

# Orleans-style virtual actors with typed grain interfaces

Raftor is a Rust take on Microsoft Orleans: grains are addressed by identity, always
exist logically, are activated on first call and deactivated when idle, and callers never
manage their lifecycle or location. Calls are typed: each message has its own response type, an
activation processes turns according to the turn model (ADR 0005), and grain code sees a
separate context. Neither Actix's lifecycle and addressing model nor the crate itself is used
(ADR 0013).

## Considered Options

- **Actix as the core model.** Rejected. An Actix `Addr<A>` points at a live, local actor
  that the caller started; Orleans references point at an identity that may have no
  activation anywhere. Actix is single-node and runs its own runtime (arbiters), and its
  handler API predates `async fn` in traits. We build on tokio and write `async fn handle`.
- **Classic actors first, virtual actors layered on later** (the Proto.Actor path). Rejected
  as the primary shape: the virtual-actor lifecycle is the point of the project and drives
  the API, so it comes first.

## Consequences

- In practice the typed API takes the shape of grain interface traits with one async method
  per message (as in Orleans and tarpc), expanded by a macro into per-message request types
  and handlers; see [`docs/research/orleans-to-rust.md`](../research/orleans-to-rust.md).
- Grain messages that cross nodes must be serializable and resolvable by type without
  reflection, so explicit type, interface and method ids and an explicit registration step
  are part of the core design, not an add-on (ADR 0008).
- Further reading: Bernstein et al., "Orleans: Distributed Virtual Actors for
  Programmability and Scalability" (2014); Proto.Actor Cluster; Akka Cluster Sharding;
  the Rust crates `coerce`, `kameo` and `ractor`/`ractor_cluster` for API ideas.

## Amendments

- 2026-12-04: Retitled from "…with an Actix-style message API". The decision was always
  interface traits expanded by a macro (Consequences); the Actix framing suggested a
  dependency that ADR 0013 rules out.
