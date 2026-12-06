//! The control plane's Raft state machine (ADRs 0002 and 0010).
//!
//! [`ControlStateMachine`] applies committed [`Command`]s to a [`ControlState`] in memory,
//! answers each with the command's [`Rejection`] if any, and snapshots the whole state with
//! postcard. It is generic over openraft's type configuration, so production and the
//! deterministic simulation share it; the network and the log store (`raftor-raft-store`)
//! are plugged in where the `Raft` is built.
//!
//! Other features read the committed state through [`ControlView`], which the state machine
//! implements, and bootstrap or join through [`ControlNode`], which [`RaftControlNode`]
//! implements over a running Raft instance, without depending on this crate.
//!
//! [`Command`]: raftor_domain::control::Command
//! [`Rejection`]: raftor_domain::control::Rejection
//! [`ControlView`]: raftor_domain::control::ControlView
//! [`ControlNode`]: raftor_domain::control::ControlNode
//! [`ControlState`]: raftor_domain::control::ControlState

#![forbid(unsafe_code)]

mod lease;
mod node;
mod state_machine;

pub use crate::lease::RaftLease;
pub use crate::node::RaftControlNode;
pub use crate::state_machine::ControlConfig;
pub use crate::state_machine::ControlStateMachine;
