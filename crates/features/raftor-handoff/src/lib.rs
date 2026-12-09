//! Handoff on the leader (ADR 0010, ROADMAP step 5): graceful, and the crash path.
//!
//! A graceful Handoff of a shard from node A to node B has two phases:
//!
//! ```mermaid
//! sequenceDiagram
//!     participant L as Leader
//!     participant A as Owner A
//!     participant B as Target B
//!     L->>L: commit BeginHandoff(S, B)
//!     Note over A: refuses new calls to S ("moving"),<br/>runs what is queued, deactivates
//!     L->>L: drain period passes
//!     L->>L: commit CompleteHandoff(S), new Epoch
//!     Note over B: activates S's grains lazily from storage
//! ```
//!
//! The owner's side lives in routing and activation: a moving shard's calls are answered
//! "moving", and its activations drain and go. This crate is the leader's side, [`run`]:
//!
//! - **Graceful:** it commits the end of each Handoff once the shard has been moving for the
//!   drain period. The leader learns nothing from the owner; a turn still running on A after
//!   the drain period is fenced by Epoch, since B writes under the new one.
//! - **Crash:** it gives every shard of a dead node to a live one with a new Epoch
//!   (`Assign`): the Handoff's target if it is active, else the active node owning the
//!   fewest shards. A Handoff whose target died goes back to its owner the same way. A node
//!   is declared dead only after it was silent for the lease period plus the drift bound
//!   (`raftor_membership::DEAD_AFTER`), so by then it has stopped serving (ADR 0004).
//! - **Leaving:** it begins a graceful Handoff of every shard of a node that is leaving
//!   (`Command::Drain`), each to the active node owning the fewest shards.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::time::Duration;

use raftor_domain::control::ControlNode;
use raftor_rt::Runtime;

mod crash;
mod graceful;
mod leaving;

/// How often the leader checks for Handoffs to complete and shards to reassign.
pub const TICK: Duration = Duration::from_millis(250);

/// Forever, while this node leads: give the shards of dead nodes to live ones, hand off the
/// shards of leaving nodes, then complete every Handoff that has been running for `drain`.
///
/// `drain` should cover the owner's cancellation grace period, so its running turns commit
/// before the target takes over. A node that becomes leader counts from when it first sees
/// the Handoff. Errors of one tick are logged and the next tick tries again.
pub async fn run(local: &dyn ControlNode, runtime: &dyn Runtime, drain: Duration) {
    let mut moving = BTreeMap::new();
    loop {
        runtime.sleep(TICK).await;
        if local.leader_view().is_none() {
            moving.clear();
            continue;
        }

        for (shard, owner) in crash::reassignments(&local.current()) {
            crash::reassign(local, shard, owner).await;
        }

        for (shard, to) in leaving::moves(&local.current()) {
            leaving::hand_off(local, shard, to).await;
        }

        let state = local.current();
        for shard in graceful::due(&state, &mut moving, TICK, drain) {
            graceful::complete(local, &state, shard).await;
        }
    }
}
