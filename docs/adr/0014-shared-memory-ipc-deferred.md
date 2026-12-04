---
status: accepted
---

# Shared-memory IPC (iceoryx2) is deferred

Raftor does not use iceoryx2 or any other shared-memory transport in v1. Node-to-node and
client-to-node traffic goes through the transport interface of ADR 0009, which has in-memory,
TCP and turmoil implementations. An iceoryx2 implementation of that interface may be added
later for a client or gateway running on the same host as a node.

iceoryx2 (0.10.1 on 2026-12-04, MIT OR Apache-2.0, actively developed) is zero-copy IPC over
shared memory with publish/subscribe, request/response and event patterns. Why not now:

- Same host only. Crossing hosts needs its Zenoh tunnel, which would be a second network stack
  next to our TCP transport.
- No async API yet (upstream issue #1002); we would bridge it into tokio on blocking threads.
- Zero-copy needs fixed-layout payloads, which doesn't fit field-tagged bilrost messages
  (ADR 0008).
- turmoil cannot simulate it, so it would need its own test path (ADR 0012).
- Shared-memory segments left behind by crashed processes and their permissions become an
  operations concern.

## Revisit when

- benchmarks show the same-host client-to-node path is a bottleneck, **and**
- iceoryx2 has a usable async API.

## Consequences

- The transport interface must not assume TCP semantics beyond ordered, reliable frames.
