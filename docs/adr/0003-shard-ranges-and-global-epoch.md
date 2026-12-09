---
status: accepted
---

# Shards are hash ranges; the epoch is the Raft log index of the assignment

A shard is a contiguous range of the 64-bit hash space of Grain Ids. A cluster starts with
256 equal ranges. An admin command splits a shard in half in place: both halves stay on the
same Shard Owner, and moving one of them is a separate Handoff. Shards are never merged in v1;
automatic, load-driven splitting comes later. A shard's epoch is the Raft log index of the
command that last assigned it, so epochs increase across the whole cluster and a split
shard's halves always carry a higher epoch than their parent. Grain State and reminders are
keyed by Grain Id, never by shard, so splits and Handoffs never move data.

## Considered Options

- **`hash mod 2^k`, doubling to split.** Rejected: every shard has to split at the same time.
- **A fixed shard count that never changes** (Akka, Restate). Rejected: we want to split hot
  shards without rehashing the cluster.
- **A counter per shard as the epoch.** Rejected: epochs of a parent and its halves could not
  be compared, which breaks the storage rule below.

## Consequences

- Storage applies one rule: reject a write when `stored.epoch > writer.epoch`.
- The shard hash must be stable and identical on every node (a fixed-seed hash such as
  xxh3), unlike randomized hashers used for local maps.

## Amendments

- 2026-12-04: A split does not disturb running activations. They stay on the same owner
  and adopt the halves' new epoch for their next write. That write passes the storage rule,
  because the stored epoch is the parent's, which is lower. Requests still carrying the parent
  epoch are rejected with the newer table version, as for any stale epoch.
- 2026-12-04: The shard hash is xxh3-64 with seed 0, chosen now, because changing it later
  remaps every grain.
- 2026-12-06: The hash input is the grain type id as four big-endian bytes followed by the
  Grain Key's canonical bytes (`GrainId::shard_hash`). A regression test pins two values,
  checked against an independent xxh3 implementation.
- 2026-12-06: Epoch-checked requests. A request carries its shard, Epoch and the sender's
  table version. The receiver first waits, within the call's remaining time, until it has
  applied the sender's table version, then runs the request only if it owns the shard under
  that Epoch. Otherwise it answers `Stale` with its own table version; the sender waits
  until it has applied that version and sends once more along the route it then reads. A
  second `Stale` fails the call with `CallError::Unavailable`, so a request reaches at most
  two nodes and the rejection never reaches the caller as an error of its own. A one-way
  message is checked the same way, but the receiver does not wait for a newer table.
- 2026-12-07: Placement (issue #127). A grain type may be `prefer_local`: it activates
  on the node of the call that activates it, not necessarily on the Shard Owner. The
  rules:
  - **Directory.** The owner keeps an in-memory directory of where each such grain
    runs. A call goes to the owner, which runs the grain itself or answers `Placed` with
    the node that runs it. The caller then sends the call to that node, marked as
    granted, under the same route.
  - **Grant.** A node runs a placed grain only while three things hold: the shard keeps
    the Epoch the grant was made under, the shard is not moving, and the node itself is
    active. Otherwise the node retires the activation.
  - **Lost directory.** The directory is neither transferred on Handoff nor rebuilt
    after a crash. Every event that loses it gives the shard a new Epoch, which voids
    every grant made under the old one: a Handoff, a crash reassignment, and a restart
    of the owner. At every start the owner commits `Command::Renew` with a random
    incarnation, which gives each of its shards a new Epoch. It places nothing until
    the control state lists that incarnation.
  - **Wait.** A node that has not yet applied a new Epoch may still run the grain under
    its old grant. So the owner places a grain only once the lease plus its drift
    (5 s) has passed since it applied the shard's current Epoch. Likewise it moves a
    grain off a host that stopped being active only once the same time has passed
    since it applied that. It notes both on every table change, not at the next call. By then, a host that missed the change has lost its lease
    and fenced itself. Like the Handoff drain, this assumes that a node holding its
    lease applies the log promptly.
  - **Version.** The owner places a grain near its caller only if the caller is active
    and at least as new as the owner (issue #123). Otherwise it keeps the grain itself.
  - **Cost.** Every Epoch change makes a placed grain wait up to 5 s, including after a
    completed Handoff, where it is not needed. Skipping the wait in that case is a
    follow-up.
  - **Not done.** Resource-aware placement, transfer of the directory on Handoff, a
    rebuild after a crash, and sender-side caching of placements with invalidations
    piggy-backed on replies. Without that cache, every call from a node that does not
    host the grain takes two hops: to the owner, then to the host.
  - **Split.** Unlike activations on their owner (2026-12-04), a split retires placed
    activations: their grants carry the parent's Epoch. The next call places them again.
- 2026-12-07: Correction to the placement amendment above. `Command::Renew` skips a shard
  that is being handed off. No grant holds for a shard while it moves, and its Handoff
  ends with a new Epoch, so it needs no renewal.
- 2026-12-07: Migration (issue #128). The Shard Owner moves a placed grain's single
  activation to another node on request (`Node::migrate`).
  - **Generation.** Every directory entry gets a generation, which grows with each
    placement the owner makes. `Placed` names it, and the granted call carries it.
  - **Protocol.** The owner holds the grain's calls and asks the node running it to
    release it. That node refuses granted calls of the released generation or an older
    one from then on (its floor), runs what is queued, and answers with the migration
    context of the grain's `#[dehydrate]` hook. The owner then hands the context to the
    target with a new generation and places the grain there. The target passes the
    context to `#[rehydrate]` when it activates the grain.
  - **Commit point.** The release answer. Without it, or when the move's request is
    cancelled, the owner keeps the grain where it ran, under a new generation, which
    that node accepts again; a call of that generation also calls off the release
    there. A release older than the grant a node holds is refused, so a late one cannot
    stop a newer activation. A context that does not reach the target is lost, and the
    grain starts from its persisted state.
  - **Restart.** Floors live in memory. A restarted node refuses granted calls sent from
    a table older than the first one in which it saw its own renewal, since they may
    stem from its earlier run.
  - **Refused.** A grain of the owner placement or `#[grain(immovable)]`, a target that
    is not active or older than the owner, a second move of a grain under way, and a
    grain the directory places nowhere under the shard's current Epoch: its next call
    places it, after the wait and the renewal that guard every placement.
  - **Lost calls.** A call admitted on the source just before the release, that reaches
    the arena after the activation went, fails with `Unavailable` instead of following
    the grain. A call refused twice as stale fails the same way.
- 2026-12-07: Least-loaded placement (issue #141). A grain type may be `least_loaded`: its
  owner places it on the active node, at least as new as the owner, that its directory
  lists the fewest grains on; the owner wins a tie, then the lowest node id. Each owner
  counts only its own directory, so the spread is even per owner, not across the cluster,
  and a deactivated grain counts until its entry is pruned. Everything else is as for
  `prefer_local`: the directory, the waits, the grants and migration.
- 2026-12-07: Forgetting idle placements (issue #141). When a placed activation goes for
  being idle, its host reports it to the owner (`Op::Idle`), at most once. The owner holds
  calls to the grain as for a move, and asks the host to give the placement up
  (`Op::Forget`). The host refuses when an activation of the grain runs there again;
  otherwise it raises its floor to the placement's generation and drops the grant, and
  the owner drops the directory entry. Without an answer, the owner keeps the grain where
  it ran under a new generation, as for a failed move. Consequences:
  - The next call places the grain anew, so a `prefer_local` grain follows its next
    caller after it went idle.
  - The lost-call window of a move applies: a call admitted on the host just before it
    gave the placement up fails with `Unavailable`.
  - The host keeps one floor per grain it gave up until the shard's Epoch changes. Floors
    do not expire by time, because a late granted request, such as a one-way message,
    has no time bound.
  - An owner that does not know the two ops fails to decode them; the report is lost and
    the entry stays, as before.
- 2026-12-07: The wait after a Handoff (issue #141). A node handed a shard starts the
  placement wait when it first saw the shard moving to it, not when it took the new
  Epoch. From the moment `BeginHandoff` applies, every node refuses the shard's grants
  (a grant needs a shard that is not moving), and a node that has not applied it fences
  itself within the wait, as for an Epoch change. With the drain period at least the wait,
  as for `raftor::Server` (both 5 s), the new owner places at once after a graceful
  Handoff. A shorter drain leaves the rest of the wait. A shard taken without a Handoff,
  or one this node first saw only after it completed, waits in full. A move seen under
  another Epoch than the last one is a new move: this node may have missed the tables in
  between. The margin after a Handoff shrinks from the drain plus the wait to the drain
  alone, so this leans harder on a node with its Lease applying the log promptly, which
  nothing checks yet (issue #158).
- 2026-12-07: Callers remember placements (issue #141). A node remembers where the owner
  placed each grain it called, with the shard's Epoch and its own table version then,
  and sends the next call straight to that node, granted, under that table version. The
  hint is used only while the shard keeps its Epoch and is not moving, and the node is
  another one and active. The host's checks keep it safe: a placement replaced by a move
  or an idle forget is below the host's floor, and one from before the host restarted is
  older than its renewal. Any answer but a reply drops the hint and sends the call to the
  owner; a transport error drops it and fails the call, which may have run. A node
  started without an incarnation has no renewal check, so like placement itself, hints
  are safe there only where nodes cannot restart. A node remembers at most 65,536 hints
  and forgets them all when full.
- 2026-12-07: The "Wait" amendment assumes that a node holding its Lease applies the log
  promptly. This is now checked: a node renews its Lease only by contacts whose commit
  index it has applied (ADR 0004, amendment of the same day, issue #158).
- 2026-12-08: A split keeps placed grains (issue #160). This supersedes the "Split" bullet
  of the placement amendment of 2026-12-07. A split keeps the shard's owner, so the
  owner's directory is not lost, and voiding grants for it only cost a re-placement and
  a 5 s wait.
  - **Assignment Epoch.** The control state records, for each shard a split made, the
    Epoch the shard was last given an owner under (`ControlState::assigned`). A split
    keeps the parent's and records it. Every other shard falls back to its own Epoch, so
    a command that assigns a shard (`Bootstrap`, `Assign`, `CompleteHandoff`, `Renew`)
    resets it without an entry: a recorded value holds only while the shard keeps the
    Epoch the split gave it. A split still gives
    both halves a new Epoch, as the body of this ADR requires, so requests under the
    parent's route are still refused as stale.
  - **Grants, directory, floors, hints and the wait** compare the assignment Epoch
    instead of the shard's Epoch, and ignore the shard's first hash. A grain's shard
    after a split descends from its shard before, and any reassignment of it on the way
    gives a higher assignment Epoch, so an equal assignment Epoch means the same owner
    without a lost directory. The wait is keyed by the assignment Epoch, so the halves
    keep the rest of their parent's wait.
  - **Writes.** A kept activation goes on writing under the Epoch it loaded under, the
    parent's. That passes the storage rule, since only the activation writes its state
    and reminders.
  - **Snapshot format 5** adds the map. Older snapshots decode with it empty, so a node
    restored from one sees the halves' own Epochs as their assignment Epochs. It then
    voids grants that other nodes keep, which costs a re-placement, never a second
    activation.
- 2026-12-08: A leaving node moves its placed grains first (issue #171). Before it asks to
  be drained, `raftor::Server` moves every grain other owners placed on it back to its
  owner (`Node::evacuate`), with the migration protocol of the 2026-12-07 amendment.
  The node is still active then, so each move commits at its release answer and needs no
  wait; the maintainer confirmed that reading. No rule above changes: the wait still
  guards every grain on a host that stopped being active. A grain that does not move,
  such as an immovable one or one placed after the evacuation, is retired at the drain
  and placed anew after the wait, as before. The issue proposed that owners move grains
  off a host once it turns leaving; that would need grants to outlive the host's active
  status, which the wait rule and the placement model rest on, and a leaving ephemeral
  member is removed as soon as it holds no shard.
- 2026-12-08: Bounded release floors (issue #141). Built. It replaces the per-grain floor
  of the 2026-12-07 amendments.
  - **Problem.** A host kept one floor per grain it gave up until the shard's assignment
    Epoch changed. A shard can keep its Epoch for a long time, so the floors grew with
    every grain that went idle or moved away. A floor cannot expire by time, because a
    late granted request has no time bound.
  - **Capped floors.** A host keeps an exact floor per grain it gave up, as before, but
    at most 4096 of them (`FLOORS` in `raftor-routing`; `NodeBuilder::placement_floors`
    changes it). When a new floor passes the cap, the host folds all floors into one
    watermark per assignment Epoch: the highest generation of the folded floors of that
    Epoch. Folding all at once needs no order among the floors, and each floor folds once,
    so the cost per floor stays constant. Below the cap a refusal is exact.
  - **Accept rule.** A host accepts a granted request if it holds the grant of that exact
    generation. Otherwise it refuses the request if the generation is at or below the
    grain's floor or the Epoch's watermark. A forget that finds the grain active again
    restores the grant, and restores the grain's floor only if no fold took it; it never
    lowers a watermark. At every table change the host drops each floor and watermark
    whose Epoch is no longer the current assignment Epoch of a shard in its table, so
    old Epochs do not pile up. A release or forget that read its route before such a
    change sets no floor for the dropped Epoch, so a fold cannot carry one into a
    watermark; no request of that Epoch is taken any more.
  - **One counter per watermark.** An Epoch is the log index of the command that set it,
    and each command assigns its shards to one owner. So an assignment Epoch names one
    owner and one run of its generation counter, since a restart renews under a new Epoch.
    The counter belongs to the node, not to a shard: every shard the node owns draws from
    it. A split keeps the owner and gives the halves the parent's assignment Epoch, so
    the halves share one watermark, and their generations still come from one counter,
    which only grows.
  - **Counter above the watermark.** The owner's counter is above every generation of its
    Epochs that any host holds. The owner draws a generation under an Epoch only while it
    owns the shard under that Epoch in its current run. The counter lives in memory, so a
    restart loses it, but at every start the node renews its shards under new Epochs. A
    shard that moves away is not renewed, but every node refuses its grants until its
    Handoff gives it a new Epoch, so the owner draws no generation under the old Epoch
    after a restart. A host also refuses a granted request from a table older than the
    owner's renewal.
  - **Safety.** A watermark is at least every floor it took, so the host refuses every
    request that a floor refused. The only new acceptance is a request for the grant that
    the host already holds, which starts no activation. A stale placement never comes
    back.
  - **Over-refusal.** Once floors fold, the host also refuses a live placement that it
    never took, if it gave up a younger placement since. For example, the owner places
    grain A under generation 5 and grain B under generation 6, and B goes idle before the
    first call to A arrives. A directory entry whose first call never reached its host,
    or that a move to its own source renewed, is refused in the same way. Split halves
    share a watermark, so a release in one half can refuse a live placement in the other.
  - **Re-placement.** When a host refuses a granted call, the caller asks the owner again
    and names the refused generation in the call's generation field. If the directory
    still places the grain under that generation, the grain is not moving, and the host
    may host it as for a new placement (active, and at least as new as the owner, issue
    #123) and was not seen gone, the owner places the grain anew on the same host under a
    new generation (`Placements::replace`). Otherwise the owner answers as before, and a
    host that stays unfit fails the call once the count below runs out. The new generation is
    above every floor and watermark of the Epoch, because the owner drew all of those
    generations earlier. The host keeps a running activation, as when a move to its own
    source keeps a grain there. The owner never moves the grain to another host on a
    refusal: the caller cannot tell a floor refusal from a stale table, so the activation
    may still run there.
  - **Liveness.** A refusal costs one more round trip to the owner. It never loops on one
    generation, because each re-placement draws a new one. A new generation is refused
    again only if the host gives up a younger placement within that round trip. A refusal
    of a granted call does not use up the caller's one retry of a stale owner answer; it
    has its own count. The caller asks the owner again at most three times per call
    (`REFUSALS`), and fails with `Unavailable` at the fourth refusal. A count bounds the
    retries, because a one-way message has no deadline.
  - **Migration.** An Adopt is a granted request too. If the target gave up a younger
    placement during the move, it refuses the Adopt, and the migration context is lost,
    as for an Adopt that does not arrive. The grain then starts from its persisted state,
    and the next call places it anew on the target. The maintainer accepted this loss.
  - **Bound.** A host keeps at most the cap of floors, and at most one watermark per
    current assignment Epoch of the shards in its table. So the watermarks are at most
    the shard count, never the grain count, and they do not grow with the Epochs a shard
    went through.
  - **Formats.** Call frames, the log and snapshots do not change. Floors and watermarks
    live in memory. The generation field of a call (`Op::Call`) that is not granted was
    always 0, and now names a refused placement. Generations start at 1, so 0 names none.
    No release exists yet, so hosts and owners ship the change together.
  - **Model check.** The placement model (issue #163) has a second part with two grains,
    capped floors, watermarks, a forget with undo, refusals and re-placements. It rejects
    a watermark that an undo lowers, a re-placement on another host, an owner that
    answers a refusal with the same generation, a watermark that outlives its Epoch, and
    floors that do not fold.
- 2026-12-09: Least-loaded placement reads counts the owner keeps per host as its
  directory changes, instead of counting the whole directory at each placement. The
  choice is the same: every entry counts, void ones until pruned.
- 2026-12-09: Correction to the migration amendment (2026-12-07). After the release, the
  owner asks the target to adopt again while the target does not answer, with a pause
  that doubles from 50 ms up to 1 s, each attempt waiting at most 1 s (at least 50 ms), until the request's time ran
  out. Only silence is retried: an explicit refusal stays final, as the refusal amendment
  accepts. A target that already holds the Adopt's placement, or a newer one, keeps no
  context from a repeated Adopt, since the grain may have used the first one. Only an
  Adopt that never got an answer in time loses the context; the move still answers
  `MIGRATED`.
