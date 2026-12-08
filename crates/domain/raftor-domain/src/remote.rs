//! Calls to grains whose Shard Owner is another node (ROADMAP step 4).
//!
//! The activation feature asks a [`Remote`] whether a grain lives elsewhere and, if so,
//! hands it the call with its arguments already encoded. The routing feature implements
//! [`Remote`] over a [`Transport`], which carries a [`Request`] (the call and the route its
//! sender used) to a named node and brings back a [`Response`].
//!
//! The receiver runs a request only if it owns the shard under the same Epoch; otherwise it
//! answers [`Response::Stale`] with its own table version, and the sender refreshes its
//! route and sends once more (ADR 0003). A second rejection fails the call with
//! [`CallError::Unavailable`], so a request reaches at most two nodes.
//!
//! While the owner hands the shard off (ADR 0010), it answers [`Response::Moving`]; the
//! sender waits for its next table and sends again, for as long as the call's deadline
//! allows.

use std::time::Duration;

use crate::BoxFuture;
use crate::CallChain;
use crate::CallError;
use crate::Epoch;
use crate::GrainId;
use crate::InterfaceId;
use crate::MethodId;
use crate::control::NodeId;

/// A grain call on its way to another node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteCall {
    /// The grain called.
    pub grain: GrainId,
    /// The interface the caller's code was built against.
    pub interface: InterfaceId,
    /// The version of that interface; the receiver serves only its own and answers
    /// [`CallError::VersionMismatch`] to any other.
    pub version: u16,
    /// The method called.
    pub method: MethodId,
    /// The arguments, encoded by the grain's generated code.
    pub args: Vec<u8>,
    /// The grains whose turns wait on this call, so the receiver can detect a cycle that
    /// crosses nodes (ADR 0005).
    pub chain: CallChain,
    /// How long the caller still waits for the reply; `None` for a one-way message. A
    /// duration, not an instant, since clocks of different nodes do not agree.
    pub timeout: Option<Duration>,
}

/// Where the Shard Owner activates a grain of a type (issue #127).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Placement {
    /// On the Shard Owner itself, which needs no directory.
    #[default]
    Owner,
    /// On the node of the call that activates it, if that node is active and runs a build
    /// at least as new as the owner's; otherwise on the owner. The owner keeps a directory
    /// of where each such grain runs, so that it stays a single activation.
    ///
    /// A node started by `raftor::Server` waits out the lease after an Epoch change and
    /// renews its shards at start. A node built directly with `NodeBuilder` does neither
    /// unless `NodeBuilder::placement` says so, which is safe only where nodes cannot
    /// restart or lose their lease.
    PreferLocal,
    /// On the node that the owner's directory lists the fewest grains on, among the active
    /// nodes that run a build at least as new as the owner's; the owner wins a tie, then
    /// the lowest node id. Each owner counts only the grains it placed, so the spread is
    /// even per owner, not across the cluster. Otherwise as [`Placement::PreferLocal`]:
    /// the owner keeps a directory, and the same waits apply (issue #141).
    LeastLoaded,
}

/// A call and the route its sender used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// The call.
    pub call: RemoteCall,
    /// The first hash of the shard the sender routed by.
    pub shard: u64,
    /// The shard's Epoch in the sender's table.
    pub epoch: Epoch,
    /// The version of the sender's table.
    pub table_version: u64,
    /// The node that sent it, where a grain placed near its caller goes (issue #127).
    pub from: NodeId,
    /// Whether the Shard Owner placed the grain on the receiver, which then runs it though
    /// it does not own the shard ([`Response::Placed`]).
    pub granted: bool,
    /// The generation of the placement a granted request or an [`Op`] other than a call
    /// acts on (issue #128). On a call to the Shard Owner that is not granted, the
    /// generation of a placement whose node refused the call, so that the owner places
    /// the grain anew on that node (issue #141). Generations start at 1, so 0 names none.
    pub generation: u64,
    /// What the request asks for.
    pub op: Op,
}

/// What a [`Request`] asks of its receiver (issue #128). Every kind carries the route its
/// sender used and passes the same shard and Epoch check.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Op {
    /// Run the call.
    #[default]
    Call,
    /// To the Shard Owner: move the grain's single activation to `to`. Answered with a
    /// [`Response::Reply`] of one byte, [`MIGRATED`] or [`REFUSED`].
    Migrate {
        /// The node to move it to.
        to: NodeId,
    },
    /// To the node running the grain under the placement of the request's generation:
    /// stop it, run what is queued, and answer with its migration context: a
    /// [`Response::Reply`] of [`MIGRATED`] followed by the context, or of [`REFUSED`] for a
    /// grain that does not move.
    Release,
    /// To the node the grain moves to: run it under the request's generation, starting
    /// from the migration context in the call's arguments.
    Adopt,
    /// To the Shard Owner, from the node the grain was placed on under the request's
    /// generation: it no longer runs there, so the owner may forget the placement
    /// ([`Op::Forget`], issue #141). Answered with [`MIGRATED`] once the owner forgot it,
    /// else [`REFUSED`]. Sent at most once and never retried: a lost one only leaves the
    /// entry in place.
    Idle,
    /// To the node a grain was placed on under the request's generation, from the Shard
    /// Owner: give up the placement if no activation of the grain runs there, and from
    /// then on refuse calls placed under that generation or an older one. Answered with
    /// [`MIGRATED`] when given up, else [`REFUSED`].
    Forget,
}

/// The first byte of a migration answer that succeeded.
pub const MIGRATED: u8 = 1;

/// The first byte of a migration answer that was refused.
pub const REFUSED: u8 = 0;

/// What a node answers to a [`Request`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    /// The node ran the call; the encoded reply.
    Reply(Vec<u8>),
    /// The node does not own the shard under the sender's Epoch; the version of its own
    /// table, which the sender waits for before it retries.
    Stale {
        /// The receiver's table version.
        table_version: u64,
    },
    /// The node owns the shard but is handing it off to `to`; the sender waits until its own
    /// table moved on and sends again, as often as the call's deadline allows.
    Moving {
        /// The node receiving the shard.
        to: NodeId,
    },
    /// The node owns the shard and placed the grain on `node` (issue #127); the sender
    /// sends the call there, granted, under the same route.
    Placed {
        /// The node that runs the grain.
        node: NodeId,
        /// The generation of this placement, which the granted request carries.
        generation: u64,
    },
}

/// Where calls to grains owned by other nodes go.
pub trait Remote: Send + Sync {
    /// Whether another node owns `grain`, so that calls to it go through [`Remote::call`].
    fn is_remote(&self, grain: &GrainId) -> bool;

    /// The Epoch under which this node owns `grain`'s shard, which its activation writes
    /// under, also while a Handoff drains the shard; `None` when another node owns it or
    /// no node does yet.
    fn epoch(&self, grain: &GrainId) -> Option<Epoch>;

    /// [`Remote::epoch`] together with the placement generation of this node's grant of
    /// `grain`, read at once, for the activation's fencing token. The generation grows each
    /// time the owner places the grain anew within one Epoch; it is 0 for a grain of the
    /// owner placement. A `Remote` that hosts grains of other placements must override
    /// this: the default reports generation 0, so such grains would get a token that does
    /// not fence their earlier placement.
    fn placement(&self, grain: &GrainId) -> Option<(Epoch, u64)> {
        self.epoch(grain).map(|epoch| (epoch, 0))
    }

    /// Whether this node may run `grain` without a call that names it, as for a reminder
    /// that is due: it serves the grain, or owns its shard and, for a grain of a non-owner
    /// [`Placement`], has placed it on itself now. By default, whether it is not remote.
    fn claim(&self, grain: &GrainId) -> bool {
        !self.is_remote(grain)
    }

    /// Whether a one-way message, a call without a deadline, can be delivered; when not,
    /// sending one fails at once, instead of being lost unseen. A client, which reaches
    /// grains only through a gateway that answers every call, cannot (issue #125).
    fn carries_one_way(&self) -> bool {
        true
    }

    /// The activation of `grain` went for being idle; tell whoever keeps its placement, so
    /// that it can forget it ([`Op::Idle`]). Best effort; by default nothing.
    fn idle(&self, grain: &GrainId) -> BoxFuture<'static, ()> {
        let _ = grain;
        Box::pin(std::future::ready(()))
    }

    /// Deliver `call` to the grain's owner and return the encoded reply.
    ///
    /// # Errors
    ///
    /// A [`CallError`] when the call could not be delivered, such as
    /// [`CallError::Unavailable`] when the owner cannot be reached.
    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>>;
}

/// Carries requests between nodes.
pub trait Transport: Send + Sync {
    /// Deliver `request` to node `to` and return its answer.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when `to` cannot be reached, or another [`CallError`]
    /// when delivery fails.
    fn send(&self, to: NodeId, request: Request)
    -> BoxFuture<'static, Result<Response, CallError>>;
}
