---
status: accepted
---

# Single activation: epoch-fenced writes, an output gate, and a node lease

For a given epoch, only that epoch's Shard Owner can commit Grain State or release visible
effects for the grains in its shard. Three mechanisms provide this:

1. Every state write is conditional on `(epoch, version)` (see ADR 0003 for the epoch rule).
2. An **output gate** is on by default for grain types with persistent state. Replies and
   one-way messages of a turn that changed state are held until that turn's commit succeeds.
   A failed commit turns them into errors and poisons the activation. A grain type can opt
   out with `#[grain(unconfirmed)]`.
3. Every node holds a **lease** renewed by contact with the Raft leader. A node that hears
   nothing for the lease period stops serving all its shards and deactivates everything.

Stored, gated grains are safe regardless of timing: a node that lost its shard may compute,
but it can neither commit nor emit. Volatile grains and grains that opted out of the gate
have no storage write to fence, so for them single activation holds only through the lease,
which assumes bounded clock drift and bounded pauses. The documentation must say so.

## Considered Options

- **Gossip or hash-ring ownership without fencing** (Proto.Actor, Horde, classic Dapr):
  duplicates during partitions, as their docs admit.
- **Leases alone** (Akka shard lease): unsafe under long pauses without a fencing token.
- **Explicit writes without a gate** (Orleans): correct only if every grain remembers to
  persist before replying.

## Consequences

- A call that needs an answer and is made mid-turn must be sent immediately; the gate only
  holds replies and one-way messages (the same limit as Cloudflare Durable Objects).
- Every state-changing call waits for one storage commit before its reply is released.

## Amendments

- 2026-12-04: Lease timing. Let `L` be the lease period and `D` an upper bound on clock-rate
  drift and process pause. A node stops serving when `L` has passed since its last
  acknowledged contact with the leader. The leader reassigns a dead or unreachable node's
  shards only after `L + D` have passed since that node's last acknowledged contact (ADR 0010).
  `L` must exceed the Raft election timeout, so that a leader change does not expire leases.
  Default values are decided with leases (ROADMAP step 4), before Handoff.
- 2026-12-04: `docs/research/orleans-to-rust.md` §4.2 said the gate also holds outgoing calls.
  This ADR is authoritative: calls made mid-turn are sent immediately.
- 2026-12-06: Output gate as built. A one-way method is `#[method(id = …, one_way)]` and
  returns nothing; its proxy method queues the message and returns at once. References
  taken from an exclusive turn's context hold one-way messages in that turn's outbox: they
  leave in order once `persist()` or the end-of-turn commit succeeds, and are discarded if
  the turn panics, its commit fails or it is dropped at its deadline. Every exclusive turn
  holds, whether or not it staged a change; a turn that staged nothing commits at once.
  Shared turns, `unconfirmed` grains and callers outside any grain send at once, and so does
  a reference kept past the turn that took it. A one-way message has no deadline and no call
  chain. `#[grain(unconfirmed)]` also releases a turn's reply before its commit.
- 2026-12-06: Lease as built. `raftor-control::RaftLease` holds the lease while less than
  `L` has passed since the last contact openraft reports: `last_leader_contact` on a
  follower, `last_quorum_acked` on the leader, so a leader cut off from its quorum loses
  its lease too. A node that never heard from a leader holds none. The domain trait
  `raftor_domain::lease::Lease` carries it to `raftor-activation`: while it is lost, new
  calls and timers fail with `Unavailable`, queued calls are answered with it, idle
  activations are deactivated at once and running ones as soon as their turn ends (at the
  latest at its deadline plus the cancellation grace). Defaults: `L` = 2 s and `D` = 3 s,
  with Raft election timeouts below 1 s. `L + D` equals `DEAD_AFTER` in
  `raftor-membership` (5 s); crash reassignment (ROADMAP step 5) must not move a dead
  node's shards earlier than that. The simulation checks that a partitioned follower and
  a partitioned leader keep the lease for at least `L / 2` and lose it within `L` more.
- 2026-12-07: `Server` installs the Lease (issue #135). Before this, only the simulation
  built a `RaftLease`, and a server node kept serving while it was cut off. The server
  replaces the defaults above (`L` = 2 s, `D` = 3 s): its longest election timeout is
  2 s, so its `L` is 3 s, which leaves `D` = 2 s. `L + D` equals `DEAD_AFTER` (5 s)
  exactly, with no slack beyond `D`. Compile-time assertions keep `L` above the
  election timeout and `L + D` at most `DEAD_AFTER`.
- 2026-12-07: The Lease is tied to the log (issue #158). A contact with the leader, or on
  the leader a quorum acknowledgement, renews the Lease only once the node has applied
  the commit index it knew at that contact (openraft's `cluster_committed`). A node that
  keeps hearing heartbeats while its apply is stuck or far behind loses its Lease `L`
  after the last contact it applied, as a node cut off does. A lag shorter than `L` costs
  nothing, since a later contact renews the Lease once the node has caught up.
  - Every metrics change records the contact, because the Host follows the Lease. A
    follower learns a commit with the next heartbeat, so the Lease can run up to one
    heartbeat interval past `L` after the commit it did not apply.
  - At most 1,024 contacts wait for their index to be applied. Past that the oldest is
    dropped, which only shortens the Lease.
- 2026-12-07: A leader that is the only voter holds its Lease without acknowledgements.
  It forms a quorum alone, so no other node can be elected while it runs, and openraft
  never records a quorum acknowledgement for it. Before this, a single-node server lost
  its Lease `L` after it was elected and fenced every grain. Its contacts still count only
  once it has applied their commit index.
- 2026-12-07: A node that finds itself paused drops its Lease (issue #162). `D` is
  assumed, not measured; a frozen VM, a stalled runtime or a clock jump longer than it
  would let a node serve after the cluster moved its shards. The Host ticks every 100 ms
  on its runtime. When a tick runs more than 1 s late, half of `D`, it calls
  `Lease::interrupted`. `RaftLease` then forgets every contact up to that moment and is
  lost until a contact after it, which the next heartbeat brings. Each tick's delay is
  recorded in the histogram `raftor.runtime.tick_delay`; its maximum is the longest
  pause seen. `DEAD_AFTER` and reassignment are unchanged.
  - This narrows the window; it does not close it. Turns that run between the resume and
    the watchdog's first late tick escape it, and so does a send between a Lease check and
    the pause.
  - A heartbeat the node received before the pause but handles after the trip counts as a
    contact after it.
  - A pause that also stops the monotonic clock is not seen. Comparing the monotonic clock
    with the wall clock would catch it, and is left for later.
  - A loaded runtime that runs a tick more than 1 s late also drops the Lease, until the
    next heartbeat.
- 2026-12-07: Grain code gets the Epoch as a fencing token (issue #161).
  `ExclusiveContext::fencing_token` returns a `FencingToken`, which is the Epoch the
  activation writes its state under. Grain code sends it with writes to systems outside
  the cluster, and the target keeps the highest token it has seen and refuses lower ones.
  - **What it guarantees:** a deposed owner that still computes after a Handoff or a crash
    reassignment holds a lower token than the new owner, so a target that checks it refuses
    its writes once the new owner has written.
  - **What it does not do:** it fences nothing at a target that does not check it. It does
    not fence a write the deposed owner makes before the new owner's first write.
  - **Placed grains:** a grain of a non-owner placement that is placed again within one
    Epoch keeps the token, for example after its host died. There, only the Lease
    separates the two hosts. Adding the placement generation would close this. The
    generation restarts with the owner, but only under a new Epoch, so the pair would
    still grow. The host does not see the generation yet, and that change is left for
    later.
- 2026-12-07: The fencing token includes the placement generation (issue #175). It is
  the Epoch followed by the generation of the host's grant, 0 for grains of the owner
  placement, and `FencingToken::get` returns both as one `u128`, with the Epoch in the high
  bits. A grain its owner places anew within one Epoch, for example after its host died,
  now gets a higher token, so the limit for placed grains in the amendment above no
  longer holds. The order holds because the owner's generation counter restarts only with
  the owner, and a restarted owner renews its shards under a new Epoch. A node started
  without an incarnation does not renew, so there a restarted owner can reuse a
  generation, as it can reuse a placement (ADR 0003).
- 2026-12-08: Failure detection stays with the Lease (issue #124). A detector such as SWIM
  could not speed up failover: a node declared dead before its Lease plus the drift bound
  ran out may still serve, and reassigning its shards then breaks single activation. What
  a caller can do safely is fail fast. After a connect to a node fails, the TCP transport
  answers calls to it with `CallError::Unavailable` at once for a back-off of 100 ms,
  doubling with each further failure up to 1 s, instead of letting each queued call wait
  out a setup timeout of its own. It is a local hint only: it decides no ownership, and
  the next connect after the back-off finds a restarted node.
