---
status: accepted
---

# The runtime stays tokio's multi-threaded scheduler

Raftor keeps running on tokio's multi-threaded scheduler (issue #131). A thread-per-core
prototype behind the `Runtime` interface did not win clearly. Its gains came from keeping a
workload on one thread, not from the per-core design, and it lost when the work needs
more than one core. The prototype lives only in the benchmark, `benches/cluster.rs`.

## Measurements

`task bench` runs `benches/cluster.rs`: three nodes in one process on a `MemoryNetwork`. A
call to a grain on another node goes through routing and the wire encoding, but not
through a socket. The four workloads:

- **ping_pong**: a grain on node 1 calls a grain on node 2 100 times in a row.
- **fan_out**: a grain calls 64 grains on all nodes at once.
- **hot_spot**: 300 callers on all nodes call one grain at once.
- **pairs**: 12 independent pairs of grains make 25 round trips each, all at once. This
  is the only workload that can use more than one core.

Each workload ran on four runtimes:

- `tokio`: tokio's multi-threaded scheduler, as a node runs today.
- `one_thread`: tokio's current-thread scheduler.
- `per_core`: one current-thread tokio runtime per core. A task stays on the worker that
  spawned it.
- `per_core_spread`: the same workers, with every task going to the next one in turn.

Measured on 2026-12-07 with criterion on an Intel i7-13700H (20 threads), in a release
build. Each figure is the median time per iteration.

| workload  | tokio   | one_thread | per_core | per_core_spread |
|-----------|---------|------------|----------|-----------------|
| ping_pong | 770 µs  | 521 µs     | 415 µs   | 12.1 ms         |
| fan_out   | 610 µs  | 258 µs     | 339 µs   | 1.04 ms         |
| hot_spot  | 2.24 ms | 1.00 ms    | 0.999 ms | 2.41 ms         |
| pairs     | 1.28 ms | 1.50 ms    | 1.50 ms  | 2.61 ms         |

- `per_core` matches `one_thread`. Spawning keeps every task of a workload on the worker
  that runs it, so the workload runs on one thread. On the three latency-bound workloads,
  both beat `tokio` by 1.5 to 2.4×: they wake no other thread.
- On `pairs`, `tokio` is about 15 % faster than both: it spreads the pairs over its
  workers.
- `per_core_spread` is the slowest everywhere. A call hops between current-thread
  runtimes, and each hop wakes a parked thread.

## Decision

- Keep `TokioRuntime` on the multi-threaded scheduler.
- A thread-per-core design pays off only when each grain's activation is pinned to a core
  and calls between grains on one core stay on it. That is placement in the activation
  layer: shards mapped to cores, and a mailbox per core. It is not a change of the
  `Runtime`. Revisit it when the activation layer is organized per core, measuring with
  this benchmark.
- A node that runs mostly latency-bound, single-caller work can be built with tokio's
  current-thread scheduler today, without code changes.
