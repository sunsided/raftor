//! The handshake that opens every connection (ADR 0009): each side states who it is, and
//! a connection between nodes that disagree on the protocol, the cluster or the grain
//! types ends before any call crosses it.
//!
//! ```mermaid
//! sequenceDiagram
//!     participant I as Initiator
//!     participant A as Acceptor
//!     I->>A: Hello (protocol, cluster, node, traffic kind, grain types)
//!     Note over A: checks protocol, cluster, grain types
//!     A-->>I: Hello (same traffic kind)
//!     Note over I: checks the same, and the traffic kind
//! ```
//!
//! Both sides run the same checks, so a mismatch ends the connection on both, each with
//! a logged reason.

use std::collections::BTreeSet;
use std::fmt;
use std::io;

use raftor_domain::GrainTypeId;
use raftor_domain::Uuid;
use raftor_domain::control::NodeId;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;

use crate::frame::read_frame;
use crate::frame::write_frame;

/// The protocol version this build speaks.
pub const PROTOCOL: u16 = 1;

/// The bytes that open every handshake. A peer of another protocol entirely sends other
/// bytes here, so it is told apart from a Raftor node with another protocol version.
const MAGIC: [u8; 4] = *b"RFTR";

/// What a connection carries. Raft and grain traffic use separate connections, so
/// heartbeats and snapshots never wait behind grain calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TrafficKind {
    /// Control-plane Raft messages.
    Cluster,
    /// Grain calls.
    Grain,
}

/// What a node says about itself when a connection opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hello {
    /// The protocol version it speaks; [`PROTOCOL`] for this build.
    pub protocol: u16,
    /// The Cluster Id it belongs to, created at bootstrap.
    pub cluster: Uuid,
    /// Its node id.
    pub node: NodeId,
    /// What the connection carries.
    pub kind: TrafficKind,
    /// The grain types it registered. In v1 every node registers the same ones.
    pub grain_types: BTreeSet<GrainTypeId>,
}

/// Why a handshake ended the connection.
#[derive(Debug)]
pub enum Refusal {
    /// The peer speaks another protocol version.
    Protocol {
        /// The peer's version.
        theirs: u16,
    },
    /// The peer belongs to another cluster.
    Cluster {
        /// The peer's Cluster Id.
        theirs: Uuid,
    },
    /// The peer registered other grain types.
    GrainTypes {
        /// The types only this node registered.
        missing_there: BTreeSet<GrainTypeId>,
        /// The types only the peer registered.
        missing_here: BTreeSet<GrainTypeId>,
    },
    /// The acceptor answered for another traffic kind than asked for.
    Kind {
        /// The kind the acceptor named.
        theirs: TrafficKind,
    },
    /// The peer's hello is not a Raftor hello.
    Malformed,
    /// The stream failed or ended.
    Io(io::Error),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol { theirs } => {
                write!(f, "peer speaks protocol {theirs}, this node {PROTOCOL}")
            }
            Self::Cluster { theirs } => write!(f, "peer belongs to cluster {theirs}"),
            Self::GrainTypes {
                missing_there,
                missing_here,
            } => write!(
                f,
                "grain types differ: peer lacks {missing_there:?}, this node lacks {missing_here:?}"
            ),
            Self::Kind { theirs } => write!(f, "peer answered for {theirs:?} traffic"),
            Self::Malformed => f.write_str("peer sent no Raftor hello"),
            Self::Io(error) => write!(f, "handshake failed: {error}"),
        }
    }
}

impl std::error::Error for Refusal {}

impl From<io::Error> for Refusal {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Open a connection on `stream` as `ours` and return the acceptor's hello.
///
/// # Errors
///
/// A [`Refusal`] when the acceptor disagrees on protocol, cluster or grain types, answers
/// for another traffic kind, or the stream fails. The refusal is logged.
pub async fn initiate<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    ours: &Hello,
) -> Result<Hello, Refusal> {
    write_frame(stream, &encode(ours)).await?;
    let theirs = receive(stream).await?;
    let checked = check(ours, &theirs).and_then(|()| {
        if theirs.kind == ours.kind {
            Ok(())
        } else {
            Err(Refusal::Kind {
                theirs: theirs.kind,
            })
        }
    });

    logged(checked.map(|()| theirs))
}

/// Accept a connection on `stream`: read the initiator's hello, check it against `ours`,
/// and answer with `ours` for the traffic kind the initiator asked for. Returns the
/// initiator's hello. On a mismatch the answer is still sent, so the initiator logs its
/// own reason, and the connection then ends. A hello of another protocol version decodes
/// only up to its version, so the answer to it names [`TrafficKind::Cluster`] in place of
/// the kind asked for; the initiator refuses on the version first.
///
/// # Errors
///
/// A [`Refusal`] when the initiator disagrees on protocol, cluster or grain types, or the
/// stream fails. The refusal is logged.
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    ours: &Hello,
) -> Result<Hello, Refusal> {
    let theirs = match receive(stream).await {
        Ok(theirs) => theirs,
        Err(refusal) => return logged(Err(refusal)),
    };

    let answer = Hello {
        kind: theirs.kind,
        ..ours.clone()
    };
    write_frame(stream, &encode(&answer)).await?;

    logged(check(&answer, &theirs).map(|()| theirs))
}

/// Log `result`'s refusal, if any, and pass it on.
fn logged(result: Result<Hello, Refusal>) -> Result<Hello, Refusal> {
    if let Err(refusal) = &result {
        tracing::warn!(%refusal, "connection refused");
    }

    result
}

/// Whether `theirs` may talk to `ours`: same protocol, cluster and grain types.
///
/// A nil Cluster Id means "not a member of any cluster yet" (ADR 0009). Cluster traffic
/// connects a fresh node to any cluster: it asks for the Cluster Id and to join, and a
/// leader replicates to it before it has applied the bootstrap. Grain traffic needs both
/// sides in the same cluster. Which RPCs a fresh peer may send is the server's to limit.
fn check(ours: &Hello, theirs: &Hello) -> Result<(), Refusal> {
    if theirs.protocol != ours.protocol {
        return Err(Refusal::Protocol {
            theirs: theirs.protocol,
        });
    }
    if !same_cluster(ours, theirs) {
        return Err(Refusal::Cluster {
            theirs: theirs.cluster,
        });
    }
    if theirs.grain_types != ours.grain_types {
        return Err(Refusal::GrainTypes {
            missing_there: ours
                .grain_types
                .difference(&theirs.grain_types)
                .copied()
                .collect(),
            missing_here: theirs
                .grain_types
                .difference(&ours.grain_types)
                .copied()
                .collect(),
        });
    }

    Ok(())
}

/// Whether `ours` and `theirs` count as one cluster for the traffic `ours` carries.
fn same_cluster(ours: &Hello, theirs: &Hello) -> bool {
    let fresh = ours.cluster.is_nil() || theirs.cluster.is_nil();
    match ours.kind {
        TrafficKind::Cluster => fresh || ours.cluster == theirs.cluster,
        TrafficKind::Grain => !fresh && ours.cluster == theirs.cluster,
    }
}

/// Read the peer's hello.
async fn receive<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Hello, Refusal> {
    let frame = read_frame(stream)
        .await?
        .ok_or_else(|| Refusal::Io(io::ErrorKind::UnexpectedEof.into()))?;

    decode(&frame).ok_or(Refusal::Malformed)
}

/// `hello`'s bytes: magic, protocol, Cluster Id, node id, kind, then the grain type count
/// and ids, big-endian. A protocol that changes this layout keeps the magic and the
/// protocol field first, so an old node still reads the version and refuses it cleanly.
#[must_use]
pub fn encode(hello: &Hello) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    out.extend_from_slice(&hello.protocol.to_be_bytes());
    out.extend_from_slice(hello.cluster.as_bytes());
    out.extend_from_slice(&hello.node.0.to_be_bytes());
    out.push(match hello.kind {
        TrafficKind::Cluster => 1,
        TrafficKind::Grain => 2,
    });
    let count = u32::try_from(hello.grain_types.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&count.to_be_bytes());
    for grain_type in &hello.grain_types {
        out.extend_from_slice(&grain_type.0.to_be_bytes());
    }

    out
}

/// The hello in `bytes`; `None` when they are not one. A hello of another protocol
/// version decodes only as far as its version, so a refusal can name the mismatch.
#[must_use]
pub fn decode(bytes: &[u8]) -> Option<Hello> {
    let rest = bytes.strip_prefix(&MAGIC)?;
    let (protocol, rest) = rest.split_first_chunk::<2>()?;
    let protocol = u16::from_be_bytes(*protocol);
    if protocol != PROTOCOL {
        return Some(Hello {
            protocol,
            cluster: Uuid::nil(),
            node: NodeId(0),
            kind: TrafficKind::Cluster,
            grain_types: BTreeSet::new(),
        });
    }

    let (cluster, rest) = rest.split_first_chunk::<16>()?;
    let (node, rest) = rest.split_first_chunk::<8>()?;
    let (&kind, rest) = rest.split_first()?;
    let kind = match kind {
        1 => TrafficKind::Cluster,
        2 => TrafficKind::Grain,
        _ => return None,
    };
    // Each id takes four bytes: a count that does not match the rest is refused before any
    // id is read. Only a hello of this protocol gets here, so the layout is exact.
    let (count, mut rest) = rest.split_first_chunk::<4>()?;
    let count = usize::try_from(u32::from_be_bytes(*count)).ok()?;
    if count.checked_mul(4)? != rest.len() {
        return None;
    }

    let mut grain_types = BTreeSet::new();
    for _ in 0..count {
        let (id, tail) = rest.split_first_chunk::<4>()?;
        grain_types.insert(GrainTypeId(u32::from_be_bytes(*id)));
        rest = tail;
    }

    rest.is_empty().then_some(Hello {
        protocol,
        cluster: Uuid::from_bytes(*cluster),
        node: NodeId(u64::from_be_bytes(*node)),
        kind,
        grain_types,
    })
}
