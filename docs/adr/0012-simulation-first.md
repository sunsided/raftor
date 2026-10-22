---
status: accepted
---

# Deterministic simulation before any multi-node code

All access to time, randomness, spawning and the network goes through a `Runtime` interface
(`raftor-rt`) with a tokio adapter and a turmoil adapter. The `Runtime` interface and a turmoil
simulation harness (`tests/sim`) exist before the first multi-node code, and seeded cluster
simulations run in CI. Concurrency internals (mailbox, activation arena) are additionally
checked with shuttle or loom, the Handoff and fencing protocol with stateright, and codecs
with proptest round trips including old-encoder to new-decoder compatibility.

Observability is part of v1: `tracing` spans around turns, calls and Handoffs, trace context
in the message header, OpenTelemetry export, and per-grain-type metrics that are never
labelled by Grain Id.

## Considered Options

- **Add simulation once the system works.** Rejected: retrofitting the `Runtime` interface
  means touching every component, and the fencing protocol is exactly what ordinary tests
  cannot exercise.
