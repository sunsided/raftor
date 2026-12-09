//! The control-plane state machine (ADRs 0003 and 0010): membership, the shard table, the
//! Cluster Id and settings.
//!
//! [`ControlState`] is plain data that changes only through [`ControlState::apply`], one
//! committed Raft log entry at a time. Applying the same log to an empty state yields the
//! same state on every node. A snapshot is the whole state, serialized with serde.
//!
//! Voters and learners are not tracked here: they are openraft's membership configuration.
//! This state records which nodes belong to the cluster and whether the leader has declared
//! them dead.
//!
//! ```mermaid
//! stateDiagram-v2
//!     [*] --> Owned: Bootstrap
//!     Owned --> Moving: BeginHandoff
//!     Moving --> Owned: CompleteHandoff (new owner, new epoch)
//!     Owned --> Owned: Assign or Split (new epoch)
//!     Moving --> Owned: Assign (new epoch)
//! ```

mod command;
mod node;
mod shard;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use serde::Deserialize;
use serde::Serialize;

use crate::BoxFuture;
use crate::Epoch;
use crate::GrainId;
use crate::GrainTypeId;
use crate::InterfaceId;
use crate::Uuid;
pub use crate::control::command::Command;
pub use crate::control::command::Rejection;
pub use crate::control::node::Admission;
pub use crate::control::node::ControlNode;
pub use crate::control::node::LeaderView;
pub use crate::control::shard::INITIAL_SHARDS;
pub use crate::control::shard::Shard;

/// Read access to the committed control-plane state, for features that act on it (routing,
/// leases, Handoff) without depending on the crate that runs Raft.
pub trait ControlView: Send + Sync {
    /// The state as of the last committed command this node applied. Its
    /// [`ControlState::last_applied`] is that command's log index; blank and membership
    /// entries after it do not count.
    fn current(&self) -> Arc<ControlState>;

    /// Completes with the state once this node has applied a command committed at a log
    /// index above `index`.
    fn applied_past(&self, index: u64) -> BoxFuture<'_, Arc<ControlState>>;
}

/// The load on each shard, which the leader balances by (issue #122).
pub trait ShardLoads: Send + Sync {
    /// The load on each shard since the last time this was asked, by the shard's first
    /// hash, summed over the members that answered. A member that does not answer counts
    /// as no load; a shard without calls may be left out.
    ///
    /// Asking resets what the members counted. The counts are not replicated, so the
    /// counts a leader asked for just before it lost the lead are gone.
    fn shard_loads(&self) -> BoxFuture<'_, BTreeMap<u64, Load>>;
}

/// The load on one shard over a period.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Load {
    /// The calls queued for its activations, whether or not their turns ran to the end.
    pub calls: u64,
    /// The calls of its busiest grain. Splitting cannot spread those: one grain stays in
    /// one half.
    pub hottest: u64,
}

impl Load {
    /// The load of `self` and `other` together, as two members report one shard around a
    /// Handoff: calls summed, saturating, and the busier hottest grain. A grain whose
    /// activation moved within the period counts on each side apart, so its share may be
    /// underestimated for that one period.
    #[must_use]
    pub fn plus(self, other: Self) -> Self {
        Self {
            calls: self.calls.saturating_add(other.calls),
            hottest: self.hottest.max(other.hottest),
        }
    }
}

/// The interface versions a node accepts calls of: `min..=max` (issue #123).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Versions {
    /// The oldest.
    pub min: u16,
    /// The newest, which its own calls use.
    pub max: u16,
}

impl Versions {
    /// Whether calls of `version` are accepted.
    #[must_use]
    pub fn accepts(self, version: u16) -> bool {
        (self.min..=self.max).contains(&version)
    }
}

/// The digest of the code that backs a grain type on a node, such as a WebAssembly
/// component's bytes (issue #197). Its text form is a multihash in hex: the algorithm's
/// code and the digest's length, then the digest, so another algorithm needs no format
/// change. A new algorithm is a new variant, appended last.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CodeDigest {
    /// SHA2-256, multihash code `0x12`.
    Sha256([u8; 32]),
}

impl CodeDigest {
    /// The multihash bytes: the algorithm's code, the digest's length, the digest.
    #[must_use]
    pub fn multihash(&self) -> Vec<u8> {
        match self {
            Self::Sha256(digest) => [&[0x12, 0x20][..], digest].concat(),
        }
    }
}

impl std::fmt::Display for CodeDigest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.multihash()
            .iter()
            .try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// The identity of a node, generated on its first start and kept in its data directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId(pub u64);

/// What the control plane knows about a member node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    /// The node serves and can receive shards.
    Active,
    /// The leader declared the node dead. Its shards wait for [`Command::Assign`]; it never
    /// becomes active again, since a restarted node with a fresh disk joins under a new id.
    Dead,
    /// The node is leaving ([`Command::Drain`]): it serves what it still owns, but receives
    /// no shards and holds no vote. [`Command::Leave`] removes it once it holds nothing.
    Leaving,
}

impl Status {
    /// Whether the node still serves: active or leaving, not dead.
    #[must_use]
    pub fn is_alive(self) -> bool {
        matches!(self, Self::Active | Self::Leaving)
    }
}

/// Cluster-wide settings, fixed at bootstrap.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settings {
    /// How many voters the leader keeps in the Raft group. Odd: 1 for a development node,
    /// otherwise 3 or 5.
    pub voters: u8,
}

/// The control plane's replicated state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlState {
    /// The index of the last log entry applied, accepted or rejected; 0 before the first.
    last_applied: u64,
    /// The cluster's identity and settings; `None` until [`Command::Bootstrap`].
    cluster: Option<(Uuid, Settings)>,
    /// Every member node.
    members: BTreeMap<NodeId, Status>,
    /// Every shard, by the first hash it covers. Only `apply` changes it: bootstrap creates
    /// shards that tile the hash space `0..=u64::MAX`, and splits keep the tiling, without
    /// gaps or overlaps.
    shards: BTreeMap<u64, Shard>,
    /// The interface versions each member stated it accepts ([`Command::Serve`]); a member
    /// that stated none is not listed. Last but one, so that a snapshot without it and
    /// [`ControlState::incarnations`] decodes with two empty maps appended.
    serves: BTreeMap<NodeId, BTreeMap<InterfaceId, Versions>>,
    /// The incarnation each member last renewed its shards under ([`Command::Renew`]).
    /// Last but one, so that a snapshot without it and [`ControlState::replicas`] decodes
    /// with two empty maps appended.
    incarnations: BTreeMap<NodeId, u64>,
    /// The replicas of each replicated shard, by its first hash ([`Command::Replicate`]).
    /// Last but one, so that a snapshot without it and [`ControlState::assigned`] decodes
    /// with two empty maps appended.
    replicas: BTreeMap<u64, BTreeSet<NodeId>>,
    /// For each shard a split made, by its first hash, the Epoch it was last assigned
    /// under and the Epoch the split gave it; see [`ControlState::assigned`]. An entry whose
    /// second Epoch is no longer the shard's is void: the shard was assigned anew since.
    /// A shard without a valid entry was assigned under its own Epoch, so `Bootstrap` and
    /// the commands that assign a shard need no entry.
    /// Last but one, so that a snapshot without it and [`ControlState::ephemeral`] decodes
    /// with two empty collections appended.
    assigned: BTreeMap<u64, (Epoch, Epoch)>,
    /// The ephemeral members ([`Command::JoinEphemeral`]). Last but one, so that a snapshot
    /// without it and [`ControlState::codes`] decodes with two empty collections appended.
    ephemeral: BTreeSet<NodeId>,
    /// The digest of the code each member stated for its grain types ([`Command::Code`]);
    /// a grain type without one is not listed. Last, so that a snapshot without it decodes
    /// with an empty map appended.
    codes: BTreeMap<NodeId, BTreeMap<GrainTypeId, CodeDigest>>,
}

impl ControlState {
    /// Apply `command`, committed at log `index`.
    ///
    /// An accepted command that assigns a shard gives it the epoch `index`, so epochs grow
    /// with the log across the whole cluster (ADR 0003). A rejected command changes nothing
    /// but [`ControlState::last_applied`]; every node rejects it the same way.
    ///
    /// # Errors
    ///
    /// [`Rejection::IndexNotIncreasing`] if `index` is not above the last applied index;
    /// [`Rejection::NotBootstrapped`] for any command but [`Command::Bootstrap`] before
    /// bootstrap; otherwise the reason `command` does not fit the current state.
    pub fn apply(&mut self, index: u64, command: Command) -> Result<(), Rejection> {
        if index <= self.last_applied {
            return Err(Rejection::IndexNotIncreasing {
                index,
                last_applied: self.last_applied,
            });
        }

        self.last_applied = index;
        if !matches!(command, Command::Bootstrap { .. }) {
            self.require_bootstrapped()?;
        }

        let epoch = Epoch(index);
        match command {
            Command::Bootstrap {
                cluster_id,
                node,
                settings,
            } => self.bootstrap(epoch, cluster_id, node, settings),
            Command::Join { node } => self.join(node),
            Command::JoinEphemeral { node } => {
                self.join(node)?;
                self.ephemeral.insert(node);
                Ok(())
            }
            Command::Leave { node } => self.leave(node),
            Command::Dead { node } => self.declare_dead(node),
            Command::Assign { shard, owner } => self.assign(epoch, shard, owner),
            Command::Split { shard } => self.split(epoch, shard),
            Command::BeginHandoff { shard, to } => self.begin_handoff(shard, to),
            Command::CompleteHandoff { shard } => self.complete_handoff(epoch, shard),
            Command::Drain { node } => self.drain(node),
            Command::Serve {
                node,
                interface,
                versions,
            } => self.serve(node, interface, versions),
            Command::Renew { node, incarnation } => self.renew(epoch, node, incarnation),
            Command::Replicate { shard, replicas } => self.replicate(shard, replicas),
            Command::Code {
                node,
                grain_type,
                digest,
            } => self.record_code(node, grain_type, digest),
        }
    }

    /// The index of the last log entry applied; 0 before the first.
    #[must_use]
    pub fn last_applied(&self) -> u64 {
        self.last_applied
    }

    /// The Cluster Id; `None` before bootstrap.
    #[must_use]
    pub fn cluster_id(&self) -> Option<Uuid> {
        self.cluster.map(|(id, _)| id)
    }

    /// The cluster's settings; `None` before bootstrap.
    #[must_use]
    pub fn settings(&self) -> Option<Settings> {
        self.cluster.map(|(_, settings)| settings)
    }

    /// Every member node and its status, by id.
    pub fn members(&self) -> impl Iterator<Item = (NodeId, Status)> + '_ {
        self.members.iter().map(|(node, status)| (*node, *status))
    }

    /// The status of `node`; `None` if it is not a member.
    #[must_use]
    pub fn status(&self, node: NodeId) -> Option<Status> {
        self.members.get(&node).copied()
    }

    /// Every shard, in hash order.
    pub fn shards(&self) -> impl Iterator<Item = &Shard> + '_ {
        self.shards.values()
    }

    /// The shard whose range starts at `first`.
    #[must_use]
    pub fn shard(&self, first: u64) -> Option<&Shard> {
        self.shards.get(&first)
    }

    /// The Epoch of the command that last gave `shard` an owner: [`Shard::epoch`], unless
    /// splits raised that since, which keep the owner (issue #160). Grants of placed
    /// grains hold under it, so a split does not void them.
    #[must_use]
    pub fn assigned(&self, shard: &Shard) -> Epoch {
        match self.assigned.get(&shard.first) {
            Some(&(assigned, split)) if split == shard.epoch => assigned,
            _ => shard.epoch,
        }
    }

    /// The shard covering `hash`; `None` only before bootstrap.
    #[must_use]
    pub fn shard_of_hash(&self, hash: u64) -> Option<&Shard> {
        self.shards
            .range(..=hash)
            .next_back()
            .map(|(_, shard)| shard)
            .filter(|shard| shard.contains(hash))
    }

    /// The load per shard, by the shard's first hash, of `calls`: pairs of a grain's shard
    /// hash and the calls it took, one pair per grain. Before bootstrap there are no shards
    /// and the result is empty.
    #[must_use]
    pub fn load_per_shard(
        &self,
        calls: impl IntoIterator<Item = (u64, u64)>,
    ) -> BTreeMap<u64, Load> {
        let mut per_shard = BTreeMap::<u64, Load>::new();
        for (hash, calls) in calls {
            if let Some(shard) = self.shard_of_hash(hash) {
                let load = per_shard.entry(shard.first).or_default();
                *load = load.plus(Load {
                    calls,
                    hottest: calls,
                });
            }
        }

        per_shard
    }

    /// The nodes that keep the records of the shard starting at `first`, in a Raft group of
    /// their own ([`Command::Replicate`], ADR 0015); `None` for a shard that keeps none.
    #[must_use]
    pub fn replicas(&self, first: u64) -> Option<&BTreeSet<NodeId>> {
        self.replicas.get(&first)
    }

    /// The first hash of a shard `node` owns, receives or replicates; `None` when it holds
    /// none and may leave.
    #[must_use]
    pub fn held_by(&self, node: NodeId) -> Option<u64> {
        let involved = self.shards.values().find(|shard| shard.involves(node));
        let replicated = || {
            self.replicas
                .iter()
                .find(|(_, replicas)| replicas.contains(&node))
        };
        involved
            .map(|shard| shard.first)
            .or_else(|| replicated().map(|(&first, _)| first))
    }

    /// Whether `node` is an ephemeral member ([`Command::JoinEphemeral`]): it never votes
    /// and never owns, receives or replicates a shard.
    #[must_use]
    pub fn is_ephemeral(&self, node: NodeId) -> bool {
        self.ephemeral.contains(&node)
    }

    /// Whether `node` may be given shards: an active member that is not ephemeral.
    #[must_use]
    pub fn takes_shards(&self, node: NodeId) -> bool {
        self.status(node) == Some(Status::Active) && !self.is_ephemeral(node)
    }

    /// Whether `node` may own the shard starting at `first`: any node may own a shard
    /// without replicas, and only a replica one with them.
    #[must_use]
    pub fn may_own(&self, first: u64, node: NodeId) -> bool {
        self.replicas
            .get(&first)
            .is_none_or(|replicas| replicas.contains(&node))
    }

    /// The incarnation `node` last renewed its shards under ([`Command::Renew`]); `None`
    /// before its first renewal. A restarted node places no grain until this is the one it
    /// drew at its start, since only then are the activations its earlier run placed retired.
    #[must_use]
    pub fn incarnation(&self, node: NodeId) -> Option<u64> {
        self.incarnations.get(&node).copied()
    }

    /// The versions of `interface` that `node` accepts; `None` when it stated none, as a
    /// node on a build before issue #123 does.
    #[must_use]
    pub fn versions(&self, node: NodeId, interface: InterfaceId) -> Option<Versions> {
        self.serves.get(&node)?.get(&interface).copied()
    }

    /// Every digest the members stated, by node and grain type ([`Command::Code`]).
    pub fn codes(&self) -> impl Iterator<Item = (NodeId, GrainTypeId, CodeDigest)> + '_ {
        self.codes.iter().flat_map(|(&node, codes)| {
            codes
                .iter()
                .map(move |(&grain_type, &digest)| (node, grain_type, digest))
        })
    }

    /// The digest of the code that backs `grain_type` on `node`; `None` when it stated none,
    /// as a node does for a compiled-in grain type (issue #197).
    #[must_use]
    pub fn code(&self, node: NodeId, grain_type: GrainTypeId) -> Option<CodeDigest> {
        self.codes.get(&node)?.get(&grain_type).copied()
    }

    /// Every member that still serves and runs `grain_type` with code other than
    /// `digest`, with its own digest. The members should run the same code, but the
    /// control state only reports a difference and does not refuse it: a rolling upgrade
    /// of a component runs two side by side (issue #197).
    pub fn other_codes(
        &self,
        grain_type: GrainTypeId,
        digest: CodeDigest,
    ) -> impl Iterator<Item = (NodeId, CodeDigest)> + '_ {
        self.codes.iter().filter_map(move |(&node, codes)| {
            let theirs = *codes.get(&grain_type)?;
            let serving = self.status(node).is_some_and(Status::is_alive);
            (serving && theirs != digest).then_some((node, theirs))
        })
    }

    /// Whether shards may move from `from` to `to` without leaving callers behind: for
    /// every interface `from` stated, `to` stated one and accepts every version `from`
    /// accepts. So during a rolling upgrade shards flow toward the new build, which still
    /// accepts the old version, never back (issue #123). A node that has not yet stated
    /// all of them, such as one that just joined, is not a target. When `from` stated
    /// nothing, as a node on a build before issue #123, any target is allowed, as before.
    #[must_use]
    pub fn at_least_as_new(&self, to: NodeId, from: NodeId) -> bool {
        let Some(from) = self.serves.get(&from) else {
            return true;
        };
        let to = self.serves.get(&to);

        from.iter().all(|(interface, from)| {
            to.and_then(|to| to.get(interface))
                .is_some_and(|to| to.min <= from.min && from.max <= to.max)
        })
    }

    /// The shard grain `id` belongs to; `None` only before bootstrap.
    #[must_use]
    pub fn shard_of(&self, id: &GrainId) -> Option<&Shard> {
        self.shard_of_hash(id.shard_hash())
    }

    /// Found the cluster: its id, its settings, `node` as first member and the initial
    /// shards, all owned by `node`.
    fn bootstrap(
        &mut self,
        epoch: Epoch,
        cluster_id: Uuid,
        node: NodeId,
        settings: Settings,
    ) -> Result<(), Rejection> {
        if self.cluster.is_some() {
            return Err(Rejection::AlreadyBootstrapped);
        }
        if settings.voters.is_multiple_of(2) {
            return Err(Rejection::EvenVoterCount(settings.voters));
        }

        self.cluster = Some((cluster_id, settings));
        self.members.insert(node, Status::Active);
        self.shards = shard::initial(node, epoch)
            .map(|shard| (shard.first, shard))
            .collect();

        Ok(())
    }

    /// Add `node` as an active member.
    fn join(&mut self, node: NodeId) -> Result<(), Rejection> {
        if self.members.contains_key(&node) {
            return Err(Rejection::AlreadyMember(node));
        }

        self.members.insert(node, Status::Active);

        Ok(())
    }

    /// Remove `node`, which must neither own, receive nor replicate a shard: a replica set
    /// is given once, so one that named a removed node could never be repaired.
    fn leave(&mut self, node: NodeId) -> Result<(), Rejection> {
        self.require_member(node)?;
        if let Some(shard) = self.held_by(node) {
            return Err(Rejection::HoldsShard { node, shard });
        }

        self.members.remove(&node);
        self.serves.remove(&node);
        self.codes.remove(&node);
        self.incarnations.remove(&node);
        self.ephemeral.remove(&node);

        Ok(())
    }

    /// Give every shard `node` owns and is not handing off `epoch`, and record
    /// `incarnation` for it; a dead node cannot renew.
    fn renew(&mut self, epoch: Epoch, node: NodeId, incarnation: u64) -> Result<(), Rejection> {
        self.require_alive(node)?;
        // A moving shard is skipped: no grant holds while it moves, and its Handoff ends
        // with a new Epoch either way.
        let owned = |shard: &&mut Shard| shard.owner == node && shard.moving_to.is_none();
        for shard in self.shards.values_mut().filter(owned) {
            shard.epoch = epoch;
        }
        self.incarnations.insert(node, incarnation);

        Ok(())
    }

    /// Record that `node` accepts `interface` at `versions`.
    fn serve(
        &mut self,
        node: NodeId,
        interface: InterfaceId,
        versions: Versions,
    ) -> Result<(), Rejection> {
        self.require_member(node)?;
        if versions.min > versions.max {
            return Err(Rejection::InvalidVersions(versions));
        }

        self.serves
            .entry(node)
            .or_default()
            .insert(interface, versions);

        Ok(())
    }

    /// Record the digest of the code that backs `grain_type` on `node`, or forget it.
    fn record_code(
        &mut self,
        node: NodeId,
        grain_type: GrainTypeId,
        digest: Option<CodeDigest>,
    ) -> Result<(), Rejection> {
        self.require_member(node)?;
        let codes = self.codes.entry(node).or_default();
        match digest {
            Some(digest) => codes.insert(grain_type, digest),
            None => codes.remove(&grain_type),
        };
        if codes.is_empty() {
            self.codes.remove(&node);
        }

        Ok(())
    }

    /// Mark `node` as leaving; a node already leaving stays so.
    fn drain(&mut self, node: NodeId) -> Result<(), Rejection> {
        if self.require_member(node)? == Status::Dead {
            return Err(Rejection::DeadNode(node));
        }

        self.members.insert(node, Status::Leaving);

        Ok(())
    }

    /// Mark `node` dead. Its shards stay assigned to it until [`Command::Assign`] moves them.
    fn declare_dead(&mut self, node: NodeId) -> Result<(), Rejection> {
        self.require_member(node)?;
        self.members.insert(node, Status::Dead);

        Ok(())
    }

    /// Give shard `first` to `owner` under `epoch`, ending any Handoff of it. A replicated
    /// shard goes only to a replica, which holds its records.
    fn assign(&mut self, epoch: Epoch, first: u64, owner: NodeId) -> Result<(), Rejection> {
        self.require_active(owner)?;
        self.require_replica(first, owner)?;
        let shard = self.shard_mut(first)?;
        shard.owner = owner;
        shard.epoch = epoch;
        shard.moving_to = None;

        Ok(())
    }

    /// Split shard `first` in half; both halves stay with its owner under `epoch`.
    fn split(&mut self, epoch: Epoch, first: u64) -> Result<(), Rejection> {
        if self.replicas.contains_key(&first) {
            // Its Raft group holds the records of the whole range.
            return Err(Rejection::Replicated(first));
        }

        let shard = self.shard_mut(first)?;
        if shard.moving_to.is_some() {
            return Err(Rejection::HandoffInProgress(first));
        }

        let parent = shard.clone();
        let upper = shard.split(epoch).ok_or(Rejection::TooSmall(first))?;
        let assigned = self.assigned(&parent);
        self.assigned.insert(first, (assigned, epoch));
        self.assigned.insert(upper.first, (assigned, epoch));
        let replaced = self.shards.insert(upper.first, upper);
        debug_assert!(replaced.is_none(), "split halves overlap another shard");
        let shards = &self.shards;
        self.assigned.retain(|first, (_, split)| {
            shards.get(first).is_some_and(|shard| shard.epoch == *split)
        });

        Ok(())
    }

    /// Start moving shard `first` to `to`.
    fn begin_handoff(&mut self, first: u64, to: NodeId) -> Result<(), Rejection> {
        self.require_active(to)?;
        self.require_replica(first, to)?;
        let owner = self.shard_mut(first)?.owner;
        self.require_alive(owner)?;
        let shard = self.shard_mut(first)?;
        if shard.moving_to.is_some() {
            return Err(Rejection::HandoffInProgress(first));
        }
        if owner == to {
            return Err(Rejection::AlreadyOwner {
                node: to,
                shard: first,
            });
        }

        shard.moving_to = Some(to);

        Ok(())
    }

    /// Finish the Handoff of shard `first`: its target becomes the owner under `epoch`. A
    /// target that died during the Handoff cannot take over; [`Command::Assign`] resolves it.
    /// A target that started leaving takes over and then hands the shard on.
    fn complete_handoff(&mut self, epoch: Epoch, first: u64) -> Result<(), Rejection> {
        let to = self
            .shard_mut(first)?
            .moving_to
            .ok_or(Rejection::NoHandoff(first))?;
        self.require_alive(to)?;
        let shard = self.shard_mut(first)?;
        shard.moving_to = None;
        shard.owner = to;
        shard.epoch = epoch;

        Ok(())
    }

    /// Keep the records of shard `first` on `replicas`: an odd set of active nodes that
    /// holds the owner, given once, and not while the shard moves.
    fn replicate(&mut self, first: u64, replicas: BTreeSet<NodeId>) -> Result<(), Rejection> {
        let shard = self.shard_mut(first)?;
        let owner = shard.owner;
        if shard.moving_to.is_some() {
            return Err(Rejection::HandoffInProgress(first));
        }
        if self.replicas.contains_key(&first) {
            return Err(Rejection::Replicated(first));
        }
        if !replicas.contains(&owner) || replicas.len().is_multiple_of(2) {
            return Err(Rejection::InvalidReplicas(first));
        }
        for node in &replicas {
            self.require_active(*node)?;
        }

        self.replicas.insert(first, replicas);

        Ok(())
    }

    /// Fail when shard `first` is replicated and `node` is none of its replicas.
    fn require_replica(&self, first: u64, node: NodeId) -> Result<(), Rejection> {
        if self.may_own(first, node) {
            Ok(())
        } else {
            Err(Rejection::NotReplica { node, shard: first })
        }
    }

    /// The shard starting at `first`, for a change.
    fn shard_mut(&mut self, first: u64) -> Result<&mut Shard, Rejection> {
        self.shards
            .get_mut(&first)
            .ok_or(Rejection::UnknownShard(first))
    }

    /// Fail unless the cluster has been bootstrapped.
    fn require_bootstrapped(&self) -> Result<(), Rejection> {
        self.cluster.map(|_| ()).ok_or(Rejection::NotBootstrapped)
    }

    /// Fail unless `node` is a member.
    fn require_member(&self, node: NodeId) -> Result<Status, Rejection> {
        self.status(node).ok_or(Rejection::UnknownNode(node))
    }

    /// Fail unless `node` is an active member that is not ephemeral, which may receive
    /// shards.
    fn require_active(&self, node: NodeId) -> Result<(), Rejection> {
        match self.require_member(node)? {
            Status::Active if self.ephemeral.contains(&node) => Err(Rejection::EphemeralNode(node)),
            Status::Active => Ok(()),
            Status::Dead => Err(Rejection::DeadNode(node)),
            Status::Leaving => Err(Rejection::LeavingNode(node)),
        }
    }

    /// Fail unless `node` is a member that still serves, active or leaving.
    fn require_alive(&self, node: NodeId) -> Result<(), Rejection> {
        match self.require_member(node)? {
            Status::Dead => Err(Rejection::DeadNode(node)),
            Status::Active | Status::Leaving => Ok(()),
        }
    }
}
