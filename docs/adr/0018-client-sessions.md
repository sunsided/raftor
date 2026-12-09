---
status: accepted
---

# Grains push to clients through sessions

A gateway client (issue #125) can call grains, but no grain can reach it: the gateway
answers calls and sends nothing unasked. Real-time workloads, such as a game that sends
updates to its players many times a second, need grains to push (issue #190). This ADR
adds that without changing the gateway protocol.

## Decision

A built-in grain, `raftor::session::Session`, is a client's mailbox:

- **Push and poll.** A grain calls `push(message)` on the session; the client calls
  `poll(after)`, which returns the waiting messages, or waits up to `POLL_WAIT` (10 s) for
  one. Both are shared turns over an in-memory queue, so a push runs while a poll waits,
  and wakes it. The wait sleeps on the node's runtime, which `SharedContext::runtime`
  now exposes, so it follows simulated time in tests. `POLL_WAIT` is under the default
  call timeout, so a waiting poll is not cut off.
- **Placement.** The grain is `prefer_local`: it lives on the node that first calls it.
  The client's first poll opens the session and returns at once, and the client hands out
  the session's key only after it, so the session lives on its gateway's node and a push
  takes one hop to it.
- **Delivery.** Messages carry sequence numbers. A poll names the last one the client
  received, and only those are dropped, so a poll whose reply is lost loses nothing: the
  next poll returns the same messages. Delivery to a live session is therefore at least
  once, in order; the client skips what it saw by sequence number.
- **Bounds.** A session keeps at most `SESSION_QUEUE` (256) messages. A push past that
  drops the oldest, and the next batch reports how many were dropped, so a slow client
  learns that it missed messages.
- **Expiry.** A push to a session not polled within `SESSION_EXPIRY` (30 s), or never
  polled, fails with an application error and empties the queue. A pusher learns that
  the client is gone, and a vanished client keeps no messages. The activation itself goes
  after the node's idle timeout, counted from the last call, which must stay well above
  `POLL_WAIT`; the default, 15 minutes, is.
- **Registration.** Applications opt in with `.grain::<Session>()` on every node and
  client, as for any grain type (ADR 0009). The type id and interface id `0xFFFF_FF00`
  are reserved for it; a grain type that takes them makes the build panic as any
  duplicate does.

A push is an ordinary call. From an exclusive turn it waits for the session's answer like
any call; a grain that pushes to many clients and must not wait for each sends one-way
messages instead, and gives up the expiry signal.

## Consequences

- No transport change: a session is a grain, polled with ordinary calls, so it goes
  through the gateway's limits, its TLS, and the node's call timeout unchanged.
- A session's messages are in memory only. They are lost when its node stops or the
  activation is deactivated, and a client that sees its session gone opens a new one.
- Each waiting poll holds one of the gateway's in-flight slots per client connection
  (`CLIENT_IN_FLIGHT`).
- Not done: sending one encoded message to many sessions at once, and a client helper
  that loops polls. Both can come once a workload needs them.

## Amendments

- 2026-12-09: Clients no longer register `Session`, or any grain type: a client's
  references go to its gateways without one (issue #211). Nodes still register it.
- 2026-12-09: A push of more than `MAX_MESSAGE` (1 MiB) fails with an application error,
  and a poll returns at most `BATCH_BYTES` (4 MiB) of messages, but at least one; the
  rest come with the next poll. An unbounded batch could exceed the 16 MiB frame limit,
  and its reply was then dropped on every poll, which jammed the session.
