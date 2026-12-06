//! Calls to grains whose Shard Owner is another node (ROADMAP step 4).
//!
//! The activation feature asks a [`Remote`] whether a grain lives elsewhere and, if so,
//! hands it the call with its arguments already encoded. The routing feature implements
//! [`Remote`] over a [`Transport`], which carries a call to a named node and brings back
//! the encoded reply.

use std::time::Duration;

use crate::BoxFuture;
use crate::CallChain;
use crate::CallError;
use crate::GrainId;
use crate::MethodId;
use crate::control::NodeId;

/// A grain call on its way to another node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteCall {
    /// The grain called.
    pub grain: GrainId,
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

/// Where calls to grains owned by other nodes go.
pub trait Remote: Send + Sync {
    /// Whether another node owns `grain`, so that calls to it go through [`Remote::call`].
    fn is_remote(&self, grain: &GrainId) -> bool;

    /// Deliver `call` to the grain's owner and return the encoded reply.
    ///
    /// # Errors
    ///
    /// A [`CallError`] when the call could not be delivered, such as
    /// [`CallError::Unavailable`] when the owner cannot be reached.
    fn call(&self, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>>;
}

/// Carries calls between nodes.
pub trait Transport: Send + Sync {
    /// Deliver `call` to node `to` and return the encoded reply.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] when `to` cannot be reached, or another [`CallError`]
    /// when delivery fails.
    fn send(&self, to: NodeId, call: RemoteCall) -> BoxFuture<'static, Result<Vec<u8>, CallError>>;
}
