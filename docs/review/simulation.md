---
title: Simulation and concurrency tests
applyTo: "tests/sim/**,crates/app/raftor/tests/**,crates/features/raftor-activation/tests/**,crates/platform/raftor-raft-store/**,crates/platform/raftor-rt/**,fuzz/**"
summary: Seeds reproduce runs, no hidden nondeterminism, shuttle and proptest models, and each new check must catch an injected fault.
---

# Simulation and concurrency tests

- A simulation seed reproduces a run exactly (`seed_reproduces_run` in `tests/sim`).
  Reject sources of nondeterminism in simulated code: OS randomness (`thread_rng`,
  `RandomState`), wall-clock time, `std::thread::spawn` and `spawn_blocking`. Use
  `raftor-rt`'s `Runtime`, the sim's `DeterministicRng` type config and paused tokio time.
- The fjall store runs with `inline_io()` in the simulation. Never use `inline_io()`
  outside tests: it does not fsync.
- The election-safety check assumes one leader per term, so the sim uses openraft's
  `leader_id_std`. Do not switch the sim to `leader_id_adv` without changing the check.
- Grain tests run on `SimRuntime` and `tokio::test(start_paused = true)`. They advance time
  with the tokio clock, never with real sleeps.
- `tests/shuttle.rs` is the only shuttle test binary. Its turn counters are process-wide,
  so all its schedules run in one `#[test]`.
- Tests that install a global or thread-default tracing subscriber run in a test binary of
  their own. tracing caches callsite interest across threads.
- A new invariant check or model test must fail on an injected fault in the code that it
  guards. State the fault that you injected in the PR.
- Property tests commit their `proptest-regressions` files. Fuzz crash reproducers become
  regular regression tests in the crate.
- The fuzz targets in `fuzz/` cover every decoder of untrusted bytes. A new decoder gets a
  target.
