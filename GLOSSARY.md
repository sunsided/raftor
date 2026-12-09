# Raftor

Raftor runs Orleans-style virtual actors across a cluster of nodes. It uses Raft consensus
to agree on where each actor lives.

Terms marked _(planned)_ name concepts from the roadmap or open issues that are not built
yet.

## Language

### Grains

**Grain**:
A virtual actor. It is addressed by its identity and always exists logically, whether or not
an activation of it is in memory.
_Avoid_: Actor (when the virtual kind is meant), entity

**Grain Type**:
The kind of a grain, with a stable numeric id. Every grain of one type has the same methods
and the same kind of state.
_Avoid_: Actor class, kind

**Grain Key**:
The part of a Grain Id that tells grains of one type apart: a number, a UUID, a string or a
compound of these.
_Avoid_: Primary key, name

**Grain Id**:
The identity of a grain: its Grain Type together with its Grain Key.
_Avoid_: Address, actor id

**Grain Interface**:
The set of methods that callers can call on a grain, with a stable numeric id and an
Interface Version. In v1 each interface has exactly one Grain Type. Declared on the grain's
`impl` block, or as an `#[interface]` trait that callers use without the implementation.
_Avoid_: Contract, service

**Interface Version**:
The version number of a Grain Interface. A node refuses calls for a version that it does not
serve.
_Avoid_: Schema version, API version

**Grain Reference**:
A handle that calls a grain by its Grain Id. It is valid whether or not the grain has an
activation.
_Avoid_: Addr, actor ref, proxy

**Activation**:
The in-memory instance of a grain on one node. It processes the messages for that grain.
_Avoid_: Instance, live actor

**Deactivation**:
The removal of an activation from memory, for example after a period without calls. The
grain itself continues to exist.
_Avoid_: Stop, kill, passivation

**Grain State**:
The persisted data of a grain. It outlives the activations of the grain.

**Storage Provider**:
A store that keeps Grain State, one record per Grain Id, and refuses writes from an older
Epoch.
_Avoid_: Backend, database, persistence layer

**Stored Grain**:
A grain whose type keeps Grain State in a Storage Provider.

**Volatile Grain**:
A grain whose type keeps no Grain State. Only the Lease protects its single activation.
_Avoid_: Stateless grain, in-memory grain

**Parallel Grain**:
A grain whose type lets Shared Turns of one activation run at the same time on different
threads.

**Unconfirmed Grain**:
A grain whose type opts out of the Output Gate: its replies and One-way Messages leave before
the commit.
_Avoid_: Ungated grain

**Local Grain**:
A grain whose calls never leave the node, so its arguments are never encoded.

**Timer**:
A call that an activation makes to itself at a fixed interval. It ends with the activation.
_Avoid_: Reminder

**Reminder**:
A durable call to a grain that repeats at a fixed interval. It survives Deactivation, node
restarts and Handoffs, and fires at least once.
_Avoid_: Timer, scheduled job

### Turns and calls

**Turn**:
The processing of one message by an activation.

**Exclusive Turn**:
A turn that may change the grain. No other turn of that activation runs during it.
_Avoid_: Write turn, locked call

**Shared Turn**:
A turn that only reads the grain. It may run together with other Shared Turns of the same
activation.
_Avoid_: Read-only call, concurrent call

**Writer Preference**:
The rule that an activation starts no new Shared Turn while an Exclusive Turn waits.

**Commit Point**:
The moment when the staged changes of a turn to Grain State go to storage: at the end of the
turn, or earlier when the turn asks for it.
_Avoid_: Save, flush, checkpoint

**Output Gate**:
The hold on the replies and One-way Messages of a turn until its Commit Point succeeds.
_Avoid_: Write barrier, buffer

**One-way Message**:
A call that expects no reply and has no deadline.
_Avoid_: Fire-and-forget, notification, event

**Call Chain**:
The list of grains whose turns wait on a call. It travels with the call across nodes.
_Avoid_: Call stack, trace

**Deadlock**:
A call whose Call Chain leads back into an activation that is busy with an Exclusive Turn.
Raftor fails it at once.
_Avoid_: Reentrancy, cycle

**Deadline**:
The time at which a call stops waiting for its reply. After it, a Shared Turn is dropped and
an Exclusive Turn gets the Cancellation Grace.
_Avoid_: Timeout (for the point in time)

**Cancellation Grace**:
The time that an Exclusive Turn has after its Deadline to stop by itself. After it, the turn
is dropped and its activation is poisoned.
_Avoid_: Grace period (alone), kill timeout

**Poisoning**:
The removal of an activation after a failure that can leave it inconsistent: a panic, a
failed commit or a forced cancellation. The next call loads the grain again from its Grain
State.
_Avoid_: Crash, restart, reset

**Quarantine**:
A period in which Raftor refuses to activate a grain, after the grain failed to activate
several times in a row.
_Avoid_: Blacklist, ban

**Application Error**:
The error that a grain method returns. It reaches the caller unchanged and does not poison
the activation.
_Avoid_: Call error, failure

**Call Error**:
A failure of the runtime, not of the grain method: for example Deadlock, Timeout,
Unavailable, Poisoned or Quarantined.
_Avoid_: Application error, system error

### Cluster and control plane

**Node**:
One Raftor process in a cluster that can host activations.
_Avoid_: Silo, server

**Cluster**:
The set of nodes that share one Cluster Id and one control plane.

**Cluster Id**:
The identity of a cluster. Bootstrap creates it, and every connection must present it.
_Avoid_: Cluster name

**Control Plane**:
The Raft group of all nodes. It replicates membership, the Shard Table and the cluster
settings.
_Avoid_: Metadata store, coordinator

**Leader**:
The node that currently leads the Control Plane. It alone declares nodes dead, keeps the
voter count and moves shards.
_Avoid_: Master, coordinator

**Voter**:
A member that votes in Raft elections and counts toward the quorum.
_Avoid_: Peer, replica

**Learner**:
A member that receives the Control Plane log but does not vote.
_Avoid_: Observer, follower (for this meaning)

**Membership**:
The set of nodes that are currently part of the cluster, each active or dead.

**Bootstrap**:
The founding of a new cluster by its Designated Node. It creates the Cluster Id and gives
every initial shard to that node.
_Avoid_: Init, genesis

**Designated Node**:
The one node that may bootstrap a cluster, and only when no peer reports a Cluster Id.
_Avoid_: Seed node, founder, primary

**Discovery**:
The way a node finds peers at startup, for example from a static list or from DNS.
_Avoid_: Service registry, gossip

**Seed**:
A peer address that Discovery returns. A new node asks it to join.
_Avoid_: Contact point

**Join**:
The admission of a new node to Membership. The node then becomes a Learner.

**Leave**:
The removal of a node from Membership after it owns and receives no shards.
_Avoid_: Decommission

**Dead Node**:
A member that the Leader declared dead after a period of silence. It does not become active
again; a fresh disk joins as a new node.
_Avoid_: Failed node, down node

**Drain** _(planned)_:
The graceful exit of a node on shutdown: it hands off all its shards, then leaves.
_Avoid_: Shutdown, evacuation

### Shards and ownership

**Shard**:
A contiguous range of the hash space of Grain Ids. Every grain belongs to exactly one shard.
A shard is named by the first hash of its range.
_Avoid_: Partition, bucket, slot

**Shard Table**:
The replicated list of all shards with their owners, Epochs and Handoffs.
_Avoid_: Routing table, ring

**Table Version**:
The position of a Shard Table in the Control Plane log. A newer table has a higher version.
_Avoid_: Table epoch

**Shard Owner**:
The node that is currently responsible for a shard and the grains in it.
_Avoid_: Shard leader, primary

**Epoch**:
The ownership generation of a shard. It increases when the shard gets a new owner or splits.
Work under an older epoch cannot take effect.
_Avoid_: Term, generation, fencing token

**Fencing**:
The refusal of work that carries an older Epoch than the current one, in storage and in
routing.

**Split**:
The division of a shard into two halves in place. Both halves stay on the same Shard Owner
with a new Epoch.
_Avoid_: Resharding, rehash

**Handoff**:
The move of a shard from one Shard Owner to another.
_Avoid_: Rebalance (for a single move), migration

**Graceful Handoff**:
A Handoff in which the old owner answers "moving" and lets its activations finish before the
new owner takes over.

**Crash Reassignment**:
A Handoff of the shards of a Dead Node, which the Leader gives directly to live nodes under
new Epochs.
_Avoid_: Failover

**Drain Period**:
The time that a shard stays in a Graceful Handoff before the Leader completes it.

**Moving Reply**:
The answer of a Shard Owner to a call for a shard in a Graceful Handoff. It names the new
owner, and the caller tries again.

**Stale Reply**:
The answer of a node to a call that carries an Epoch which this node does not own. It names
the Table Version of the node, and the caller tries again once.
_Avoid_: Redirect

**Route**:
The Shard Owner, Epoch and Table Version that a sender uses for a call.

**Lease**:
The permission of a node to serve its shards. Contact with the Leader keeps it alive. A node
whose lease lapses stops serving.
_Avoid_: Heartbeat, timeout

**Lease Period**:
The time without contact with the Leader after which a node loses its Lease.

**Drift Bound**:
The upper limit on clock drift and process pause. The Leader waits for the Lease Period plus
this bound before it moves the shards of a silent node.

**Placement**:
The choice of the node on which a grain is activated. Today every grain activates on its
Shard Owner.

**Grain Directory** _(planned)_:
A per-shard record, kept by the Shard Owner, of the node that hosts each activation, so that
a grain can live on a node other than its Shard Owner.
_Avoid_: Registry, lookup table

**Migration** _(planned)_:
The move of a single activation, with its in-memory state, to another node.
_Avoid_: Handoff

**Balancing** _(planned)_:
The Leader's work to spread shards evenly over nodes, one Handoff at a time.
_Avoid_: Rebalance (for a single move)

**Replicated Shard**:
A shard whose Grain State lives in its Replica Group instead of a Storage Provider of its
own. Only its Replicas may own it.

**Replica**:
One of the fixed, odd set of nodes that keep a Replicated Shard's records.
_Avoid_: Voter (a Control Plane role), copy

**Replica Group**:
The Raft group of a Replicated Shard's Replicas, separate from the Control Plane. Its leader
is the Shard Owner; elections start only when asked.

**Helper**:
A Replica that campaigns in its Replica Group when the Shard Owner asks, so that its log
reaches an owner whose log is behind. It never serves reads or writes.

### Network

**Transport**:
The way nodes exchange calls and Control Plane messages. Today it is in-memory. A TCP
transport comes with ROADMAP step 6.

**Traffic Kind** _(planned)_:
The class of a connection: Control Plane traffic or grain traffic. Each kind uses its own
connections.

**Handshake** _(planned)_:
The first exchange on a connection. It checks protocol version, Cluster Id, node id, Traffic
Kind and registered Grain Types.

**Security Mode** _(planned)_:
How a node protects its connections: `tls`, `mesh` or `insecure_dev`.

**Gateway**:
An entry point through which clients outside the cluster call grains (issue #125). A node
serves it on an address of its own, and a `Client` calls through it.
_Avoid_: Proxy, edge node

**Client Session**:
A grain that queues messages for one connected client, which fetches them with long polls
through a Gateway (issue #190, ADR 0018). Grains push to it; it expires once its client
stops polling.
_Avoid_: Subscription, channel

**Multiaddr** _(planned, idea only)_:
A self-describing address for a node, a shard or a grain, so that the address of a thing and
its route compose (issue #87).

## Open questions

- **Grain Directory.** The previous glossary described the directory as built. The code has
  no directory: every grain activates on its Shard Owner (research "phase 1"). This glossary
  marks the term as planned.
- **Epoch.** The previous definition said the Epoch increases "with every change of Shard
  Owner". A Split also gives a new Epoch without a change of owner. This glossary uses "new
  owner or split".
- **Drain.** "Drain" has three uses: the Drain Period of a Graceful Handoff, the planned drain
  of a node on SIGTERM, and an activation that empties its queue. Should one of them get
  another name?
- **Handoff confirmation.** ADR 0010 says the old owner confirms the end of a Graceful
  Handoff. As built, the Leader completes it after a fixed Drain Period and the owner sends
  no confirmation. The ADR amendment records this, but the main text still says "confirms".
- **Node and host.** The code calls the grain runtime of a node a "host" (`Host`,
  `HostBuilder`) and its Raft part a "control node". Is "Host" a domain term, or only a code
  name for the part of a Node that runs activations?
- **Poisoned.** `CallError::Poisoned` covers a failed turn (ADR 0008) and also calls queued on
  an activation that failed to activate (ADR 0006). Those are two different failures under
  one name.
