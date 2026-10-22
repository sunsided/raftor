# Raftor

Raftor runs Orleans-style virtual actors across a cluster of nodes, using Raft consensus
to agree on where each actor lives.

## Language

### Grains

**Grain**:
A virtual actor: an entity addressed by its identity that always exists logically, whether
or not it is currently in memory anywhere.
_Avoid_: Actor (when the virtual kind is meant), entity

**Grain Id**:
The identity of a grain: its grain type together with its key.
_Avoid_: Address, actor id

**Grain Reference**:
A handle for calling a grain by its Grain Id, valid whether or not the grain has an
activation.
_Avoid_: Addr, actor ref, proxy

**Activation**:
The in-memory instance of a grain on one node, processing its messages.
_Avoid_: Instance, live actor

**Deactivation**:
Removing a grain's activation from memory, for example after it has been idle; the grain
itself keeps existing.
_Avoid_: Stop, kill, passivation

**Turn**:
The processing of one message by an activation.

**Exclusive Turn**:
A turn that may change the grain and during which no other turn of that activation runs.
_Avoid_: Write turn, locked call

**Shared Turn**:
A turn that only reads the grain and may run alongside other shared turns of the same
activation.
_Avoid_: Read-only call, concurrent call

**Commit Point**:
The moment a turn's staged changes to Grain State are written to storage: at the end of the
turn, or earlier when the turn asks for it.
_Avoid_: Save, flush, checkpoint

**Output Gate**:
The hold placed on a turn's replies and one-way messages until its Commit Point succeeds.
_Avoid_: Write barrier, buffer

**Poisoning**:
Discarding an activation after its turn failed in a way that may have left it inconsistent; the
grain is loaded again from its Grain State on the next call.
_Avoid_: Crash, restart, reset

**Quarantine**:
Refusing to activate a grain after it has failed repeatedly while activating.
_Avoid_: Blacklist, ban

**Migration**:
Moving a single activation, with its in-memory state, to another node.

**Grain State**:
The persisted data of a grain, which outlives its activations.

### Cluster

**Node**:
One Raftor process in a cluster that can host activations.
_Avoid_: Silo, server

**Shard**:
A range of the grain space; every grain belongs to exactly one shard, determined by its Grain
Id. Shards can be split.
_Avoid_: Partition, bucket, slot

**Shard Owner**:
The node currently responsible for a shard and the grains in it.
_Avoid_: Shard leader, primary

**Epoch**:
A shard's ownership generation, increasing with every change of Shard Owner; work done under
an older epoch cannot take effect.
_Avoid_: Term, generation, fencing token

**Handoff**:
Moving a shard from one Shard Owner to another.
_Avoid_: Rebalance (for a single move), migration

**Grain Directory**:
The record of which node hosts each grain's activation, kept per shard by its Shard Owner.
_Avoid_: Registry, lookup table

**Lease**:
A node's permission to serve its shards, kept alive by contact with the Raft leader; a node
whose lease lapses stops serving.
_Avoid_: Heartbeat, timeout

**Cluster Id**:
The identity of a cluster, created at bootstrap, that every connection must present.
_Avoid_: Cluster name

**Placement**:
Choosing the node on which a grain is activated.

**Membership**:
The set of nodes currently part of the cluster.
