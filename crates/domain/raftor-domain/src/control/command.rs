//! The commands the control-plane log carries, and why one can be rejected.

use std::collections::BTreeSet;
use std::fmt;

use serde::Deserialize;
use serde::Serialize;

use crate::GrainTypeId;
use crate::InterfaceId;
use crate::Uuid;
use crate::control::CodeDigest;
use crate::control::NodeId;
use crate::control::Settings;
use crate::control::Versions;

/// One change to the control-plane state, proposed to the leader and applied once
/// committed. Shards are named by the first hash of their range.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    /// Found the cluster: set its id and settings, make `node` its first member and give
    /// it every initial shard.
    Bootstrap {
        /// The new Cluster Id.
        cluster_id: Uuid,
        /// The bootstrap node.
        node: NodeId,
        /// The cluster's settings.
        settings: Settings,
    },
    /// Add `node` as an active member.
    Join {
        /// The joining node.
        node: NodeId,
    },
    /// Remove `node`, once it neither owns nor receives a shard.
    Leave {
        /// The leaving node.
        node: NodeId,
    },
    /// Declare `node` dead.
    Dead {
        /// The node that stopped responding.
        node: NodeId,
    },
    /// Give `shard` to `owner` with a new epoch, cancelling any Handoff of it. The crash
    /// path of ADR 0010.
    Assign {
        /// The shard.
        shard: u64,
        /// Its new owner; must be active.
        owner: NodeId,
    },
    /// Split `shard` in half in place, both halves with a new epoch (ADR 0003). The halves
    /// keep the parent's assignment Epoch ([`ControlState::assigned`](crate::control::ControlState::assigned)),
    /// so grants of placed grains survive the split.
    Split {
        /// The shard.
        shard: u64,
    },
    /// Start a graceful Handoff of `shard` to `to` (ADR 0010).
    BeginHandoff {
        /// The shard.
        shard: u64,
        /// The receiving node; must be active and not the owner.
        to: NodeId,
    },
    /// Finish the Handoff of `shard`: the receiving node becomes owner with a new epoch.
    CompleteHandoff {
        /// The shard.
        shard: u64,
    },
    /// Mark `node` as leaving (ADR 0010): it receives no more shards, its shards are handed
    /// off, and it loses its vote; once it holds nothing, [`Command::Leave`] removes it.
    Drain {
        /// The leaving node.
        node: NodeId,
    },
    /// Record that `node` accepts calls of `interface` at `versions` (issue #123), replacing
    /// what it stated before, as a node restarted on a new build does. Appended last: an
    /// older build cannot decode it (ADR 0008, amendment 2026-12-07).
    Serve {
        /// The serving node.
        node: NodeId,
        /// The interface.
        interface: InterfaceId,
        /// The versions it accepts.
        versions: Versions,
    },
    /// Give every shard `node` owns a new Epoch, as the node does at every start (issue
    /// #127): activations another node runs for it under the old Epoch then retire, since
    /// the restarted node lost its record of them. A shard it is handing off is skipped: no
    /// grant holds for a shard while it moves, and its Handoff ends with a new Epoch, so it
    /// needs no renewal. A dead node cannot renew. Appended last: an older build cannot
    /// decode it (ADR 0008).
    Renew {
        /// The restarted node.
        node: NodeId,
        /// A number the node drew at this start, so that it tells its own renewal from one
        /// of an earlier start ([`ControlState::incarnation`]).
        ///
        /// [`ControlState::incarnation`]: crate::control::ControlState::incarnation
        incarnation: u64,
    },
    /// Keep the grain records of `shard` in a Raft group of its own on `replicas` (issue
    /// #130, ADR 0015). The set holds the owner, has an odd size, and names active nodes
    /// only; it is fixed once given, and not given while the shard moves. From then on the shard goes only to a replica, and it
    /// is not split. Appended last: an older build cannot decode it (ADR 0008).
    Replicate {
        /// The shard.
        shard: u64,
        /// The nodes that keep its records.
        replicas: BTreeSet<NodeId>,
    },
    /// Add `node` as an active, ephemeral member (issue #169): it never votes and never
    /// owns, receives or replicates a shard, so a short-lived node causes no Handoff and no
    /// voter change. It hosts grains placed near their callers, as any active member does.
    /// Appended last: an older build cannot decode it (ADR 0008).
    JoinEphemeral {
        /// The joining node.
        node: NodeId,
    },
    /// Record that the code backing `grain_type` on `node` has `digest`, or with `None`
    /// that it has none to state, as a compiled-in grain type (issue #197). It replaces
    /// what the node stated before, as a node restarted with another component does.
    /// Appended last: an older build cannot decode it (ADR 0008).
    Code {
        /// The node.
        node: NodeId,
        /// The grain type.
        grain_type: GrainTypeId,
        /// The digest of its code.
        digest: Option<CodeDigest>,
    },
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bootstrap {
                cluster_id, node, ..
            } => write!(f, "bootstrap cluster {cluster_id} on node {}", node.0),
            Self::Join { node } => write!(f, "join node {}", node.0),
            Self::JoinEphemeral { node } => write!(f, "join node {} as ephemeral", node.0),
            Self::Leave { node } => write!(f, "leave node {}", node.0),
            Self::Dead { node } => write!(f, "node {} dead", node.0),
            Self::Assign { shard, owner } => {
                write!(f, "assign shard {shard:#018x} to node {}", owner.0)
            }
            Self::Split { shard } => write!(f, "split shard {shard:#018x}"),
            Self::BeginHandoff { shard, to } => {
                write!(f, "begin handoff of shard {shard:#018x} to node {}", to.0)
            }
            Self::CompleteHandoff { shard } => {
                write!(f, "complete handoff of shard {shard:#018x}")
            }
            Self::Drain { node } => write!(f, "drain node {}", node.0),
            Self::Serve {
                node,
                interface,
                versions,
            } => write!(
                f,
                "node {} serves interface {} at versions {}..={}",
                node.0, interface.0, versions.min, versions.max
            ),
            Self::Renew { node, .. } => write!(f, "renew the shards of node {}", node.0),
            Self::Code {
                node,
                grain_type,
                digest: Some(digest),
            } => write!(
                f,
                "node {} runs grain type {} as {digest}",
                node.0, grain_type.0
            ),
            Self::Code {
                node, grain_type, ..
            } => write!(
                f,
                "node {} states no code for grain type {}",
                node.0, grain_type.0
            ),
            Self::Replicate { shard, replicas } => {
                let nodes: Vec<u64> = replicas.iter().map(|node| node.0).collect();
                write!(f, "replicate shard {shard:#018x} on nodes {nodes:?}")
            }
        }
    }
}

/// Why a committed command left the state unchanged.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rejection {
    /// The log index is not above the last applied one: a bug in the caller.
    IndexNotIncreasing {
        /// The index given.
        index: u64,
        /// The last index applied.
        last_applied: u64,
    },
    /// The cluster has already been bootstrapped.
    AlreadyBootstrapped,
    /// The cluster has not been bootstrapped yet.
    NotBootstrapped,
    /// A Raft group needs an odd voter count.
    EvenVoterCount(u8),
    /// The node is already a member.
    AlreadyMember(NodeId),
    /// The node is not a member.
    UnknownNode(NodeId),
    /// The node is dead.
    DeadNode(NodeId),
    /// No shard starts at this hash.
    UnknownShard(u64),
    /// The node still owns, receives or replicates this shard.
    HoldsShard {
        /// The node.
        node: NodeId,
        /// The shard.
        shard: u64,
    },
    /// The shard is already being handed off.
    HandoffInProgress(u64),
    /// The shard is not being handed off.
    NoHandoff(u64),
    /// The node already owns the shard.
    AlreadyOwner {
        /// The node.
        node: NodeId,
        /// The shard.
        shard: u64,
    },
    /// The shard covers a single hash and cannot be split.
    TooSmall(u64),
    /// The node is leaving and receives no shards.
    LeavingNode(NodeId),
    /// The oldest version is above the newest.
    InvalidVersions(Versions),
    /// The shard keeps its records in a Raft group on its replicas, which are fixed: it
    /// already has them, or it cannot be split (ADR 0015).
    Replicated(u64),
    /// The node keeps no records of the replicated shard, so it cannot own it.
    NotReplica {
        /// The node.
        node: NodeId,
        /// The shard.
        shard: u64,
    },
    /// A replica set that lacks the shard's owner, or whose size is even or zero.
    InvalidReplicas(u64),
    /// The node is an ephemeral member, which holds no shard (issue #169).
    EphemeralNode(NodeId),
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IndexNotIncreasing {
                index,
                last_applied,
            } => write!(
                f,
                "index {index} is not above the last applied {last_applied}"
            ),
            Self::AlreadyBootstrapped => f.write_str("the cluster is already bootstrapped"),
            Self::NotBootstrapped => f.write_str("the cluster is not bootstrapped"),
            Self::EvenVoterCount(voters) => write!(f, "voter count {voters} is even"),
            Self::AlreadyMember(node) => write!(f, "node {} is already a member", node.0),
            Self::UnknownNode(node) => write!(f, "node {} is not a member", node.0),
            Self::DeadNode(node) => write!(f, "node {} is dead", node.0),
            Self::UnknownShard(shard) => write!(f, "no shard starts at {shard:#018x}"),
            Self::HoldsShard { node, shard } => {
                write!(f, "node {} still holds shard {shard:#018x}", node.0)
            }
            Self::HandoffInProgress(shard) => write!(f, "shard {shard:#018x} is moving"),
            Self::NoHandoff(shard) => write!(f, "shard {shard:#018x} is not moving"),
            Self::AlreadyOwner { node, shard } => {
                write!(f, "node {} already owns shard {shard:#018x}", node.0)
            }
            Self::TooSmall(shard) => write!(f, "shard {shard:#018x} covers one hash"),
            Self::LeavingNode(node) => write!(f, "node {} is leaving", node.0),
            Self::InvalidVersions(versions) => {
                write!(f, "versions {}..={} are empty", versions.min, versions.max)
            }
            Self::Replicated(shard) => write!(f, "shard {shard:#018x} has fixed replicas"),
            Self::NotReplica { node, shard } => {
                write!(f, "node {} is no replica of shard {shard:#018x}", node.0)
            }
            Self::InvalidReplicas(shard) => write!(
                f,
                "replicas of shard {shard:#018x} must be an odd set holding its owner"
            ),
            Self::EphemeralNode(node) => write!(f, "node {} is ephemeral", node.0),
        }
    }
}

impl std::error::Error for Rejection {}
