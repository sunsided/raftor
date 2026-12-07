//! What replicas of one group send each other: openraft's RPCs, and the two of ADR 0015's
//! failover ([`GroupRequest::Probe`] and [`GroupRequest::Campaign`]).

use std::io;

use openraft::alias::LogIdOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::VoteOf;
use openraft::raft::AppendError;
use openraft::raft::AppendResult;
use openraft::raft::ConflictHint;
use serde::Deserialize;
use serde::Serialize;

use crate::records::ReplicaConfig;

/// A request to the replica of one group on another node.
///
/// openraft's requests travel encoded, so that this type, and every [`Transport`], stays
/// free of the type configuration. (A generic request type that holds openraft's entries
/// also crashes rustdoc 1.100 while it synthesizes auto-trait impls.)
///
/// [`Transport`]: crate::Transport
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupRequest {
    /// Replicate log entries: an encoded `AppendEntriesRequest`.
    Append(Vec<u8>),
    /// Ask for a vote: an encoded `VoteRequest`.
    Vote(Vec<u8>),
    /// Install a full snapshot: the sender's vote, the snapshot's meta and its bytes,
    /// encoded.
    Snapshot(Vec<u8>),
    /// Ask whether the replica holds any log or vote of the group. An owner with an empty
    /// log initializes the group only when a majority hold none.
    Probe,
    /// Ask the replica to campaign, so that its log reaches the sender, which the control
    /// state names as owner but whose log is behind.
    Campaign,
}

/// The reply to a [`GroupRequest`] of the same name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum GroupReply {
    /// The append's result, encoded.
    Append(Vec<u8>),
    /// The vote's result: an encoded `VoteResponse`.
    Vote(Vec<u8>),
    /// The snapshot's result: an encoded `SnapshotResponse`.
    Snapshot(Vec<u8>),
    /// Whether the replica holds a log or vote of the group.
    Probe {
        /// `true` when it does.
        has_log: bool,
    },
    /// Whether the replica started an election.
    Campaign {
        /// `true` when it did.
        started: bool,
    },
}

/// A full snapshot, as [`GroupRequest::Snapshot`] carries it.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) struct SnapshotRequest<C: ReplicaConfig> {
    /// The sender's vote.
    pub(crate) vote: VoteOf<C>,
    /// What the snapshot covers.
    pub(crate) meta: SnapshotMetaOf<C>,
    /// The snapshot's bytes.
    pub(crate) data: Vec<u8>,
}

/// `value`, encoded for a [`GroupRequest`] or [`GroupReply`].
pub(crate) fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// The value [`encode`] wrote into `bytes`.
pub(crate) fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> io::Result<T> {
    postcard::from_bytes(bytes).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// An [`AppendResult`] in a form serde can carry.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub(crate) enum AppendReply<C: ReplicaConfig> {
    /// The entries were accepted, up to this log id.
    Accepted(Option<LogIdOf<C>>),
    /// The follower's log conflicts with the request.
    Conflict {
        /// The conflicting log id of the request.
        log_id: LogIdOf<C>,
        /// Log ids the follower suggests to resume from.
        hint: Option<Vec<LogIdOf<C>>>,
    },
    /// The follower saw a higher vote.
    HigherVote(VoteOf<C>),
}

impl<C: ReplicaConfig> From<AppendResult<C>> for AppendReply<C> {
    fn from(result: AppendResult<C>) -> Self {
        match result {
            Ok(log_id) => Self::Accepted(log_id),
            Err(AppendError::Conflict { log_id, hint }) => Self::Conflict {
                log_id,
                hint: hint.map(|hint| hint.log_ids),
            },
            Err(AppendError::HigherVote(vote)) => Self::HigherVote(vote),
        }
    }
}

impl<C: ReplicaConfig> From<AppendReply<C>> for AppendResult<C> {
    fn from(reply: AppendReply<C>) -> Self {
        match reply {
            AppendReply::Accepted(log_id) => Ok(log_id),
            AppendReply::Conflict { log_id, hint } => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendReply::HigherVote(vote) => Err(AppendError::HigherVote(vote)),
        }
    }
}
