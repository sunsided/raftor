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

## Amendments

- 2026-12-06: The runtime's clock uses the `timebridge` vocabulary. `Runtime` extends
  `MonotonicClock<Instant = tokio::time::Instant>`, read with `read()`, for elapsed time and
  deadlines, and `WallClock`, read with `now()` as a `Timestamp`, for calendar time.
  `TokioRuntime` takes wall time from the operating system through `timebridge-clock`. In
  `SimRuntime`, wall time starts at `SIM_EPOCH` (2025-01-01T00:00:00Z) and advances with
  simulated time, so a seed also fixes wall time. Only `raftor-rt` may use `timebridge-clock`.
- 2026-12-07: Trace export as built (`raftor-telemetry`, feature `otlp`, issue #29).
  - With `OTEL_EXPORTER_OTLP_ENDPOINT` set, `raftor_telemetry::init` exports spans over
    OTLP/HTTP (protobuf) as service `raftor`, in batches on the SDK's own thread. Unset,
    it only prints, as before. The `raftor` crate turns the feature on by default.
  - `RAFTOR_LOG` filters what is printed, `RAFTOR_TRACE` what is exported. By default the
    export includes Raftor's turn and call spans, which are at debug level.
  - A grain call carries the W3C trace context of its caller in the frame's trace field.
    The caller's `call` span, the owner's `remote call` span and its `turn` span are one
    trace. A turn's span is a child of the span its call was made in, also within a node.
  - Loading an activation runs in an `activate` span.
- 2026-12-07: Metrics as built (issue #29).
  - `raftor-activation` records through the OpenTelemetry metrics API, not the `metrics`
    crate. The same OTLP pipeline exports both signals, with no bridge crate and no
    Prometheus listener, which would open a socket outside `raftor_rt::net`.
  - Per grain type: `raftor.activations`, `raftor.deactivations`, `raftor.poisonings`,
    `raftor.deadlocks` (counters), and `raftor.turn.duration` (histogram, milliseconds,
    timers included). The only attribute is `grain_type`, never a Grain Id.
  - The instruments bind to the global meter provider when the node is built, so
    telemetry is installed first. `init` exports every 60 s and when it is dropped.
  - Mailbox depth and Output Gate wait time are not recorded yet.
- 2026-12-07: QUIC bypasses the runtime (issue #103). `raftor_rt::net` re-exports quinn
  behind the `quic` feature, for app crates only, as it does for TCP and Unix sockets.
  quinn opens its own UDP sockets and runs its own timers and tasks on tokio. So
  simulations cannot drive a QUIC connection. QUIC is tested on real sockets only.
- 2026-12-08: A one-way message's turn starts a trace of its own. It has a span link to
  the turn that sent the message (issue #200). The sender does not wait for the message.
  In `tracing`, a child span keeps its parent open. So before, the sender's turn stayed
  open until the message's turn ended, and fan-out built one trace without bound. A call's
  caller waits, so a call's turn stays a child of the caller's span. Tests that read
  exported spans run in the `spans` test binary, which installs the subscriber.
- 2026-12-08: A call's trace shows where its time went (issue #199). Its `turn` span
  records how long the call waited in the mailbox as `queue_ms`, and the histogram
  `raftor.turn.queue_wait` collects the same per grain type. Loading an activation runs in
  an `activate` span under the first call that needed it, so a cold start's storage read
  is part of that call's trace; a one-way message, timer or reminder that activates a
  grain still starts a root span. The commit's Output Gate wait is not recorded yet.
- 2026-12-10: Metrics per grain type, phase 1 of issue #229. This supersedes "milliseconds"
  and "the only attribute" in the amendment of 2026-12-07.
  - Durations are in seconds, with explicit buckets from 100 µs to 30 s:
    `raftor.turn.duration`, `raftor.turn.queue_wait`, `raftor.runtime.tick_delay`, and the
    new `raftor.storage.duration` (`op` = `read` or `write`, `outcome` = `ok`, `conflict`
    or `unavailable`) and `raftor.commit.duration` (the commit point of exclusive turns,
    which is the wait the Output Gate puts on replies).
  - New counters: `raftor.activation.failures`, `raftor.quarantines` (failures that start
    or extend one), `raftor.mailbox.rejected`, `raftor.reminders.fired` (`missed`: whether
    earlier ticks did not fire), `raftor.migrations` (grains that moved here with their
    context), `raftor.calls.server` and `raftor.calls.client`.
  - New gauges, observed per node: `raftor.activations.live` and `raftor.mailbox.depth`
    (the most turns queued at one activation of the type).
  - Turn duration, queue wait and the call counters carry `method`, the declared method id.
    The call counters carry `error`: the `CallError` variant name, or `ok`.
  - Every data point carries `grain_type`. Attributes take only bounded values: never a
    Grain Id or a Grain Key. `tests/metrics.rs` pins the allowed attribute keys.
