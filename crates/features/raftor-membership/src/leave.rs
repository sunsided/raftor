//! Leaving the cluster gracefully (ADR 0010): the node side of a drain.

use std::io;
use std::time::Duration;

use raftor_domain::control::Admission;
use raftor_domain::control::ControlNode;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_rt::Runtime;

use crate::join::PeerClient;

/// How often a leaving node checks whether its shards are gone.
pub const LEAVE_TICK: Duration = Duration::from_millis(250);

/// Leave the cluster: ask the leader to drain `node`, this node, then wait until it holds
/// no shard, so the process can exit without failing a call. The leader hands each shard
/// off, takes the node's vote, and removes it afterwards.
///
/// Returns whether every shard left within `limit`. When it did not, the caller exits
/// anyway: the node then falls silent, is declared dead, and the crash path reassigns
/// what it still holds.
///
/// # Errors
///
/// Fails when the local Raft node fails or the leader rejects the drain. A node declared dead
/// meanwhile returns `false` at once: dead is final, and the crash path takes its shards.
/// So does an active node with no other active member: no peer can take its shards, which
/// stay on it, so the result is `false`.
pub async fn leave(
    node: NodeId,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
    runtime: &dyn Runtime,
    limit: Duration,
) -> io::Result<bool> {
    // A lone member has no peer to take its shards. A wait cannot change that, so it
    // returns at once. A node that is not a member yet keeps the wait below.
    let state = local.current();
    let member = state.status(node) == Some(Status::Active);
    let others = state
        .members()
        .any(|(id, status)| id != node && status == Status::Active);
    if member && !others {
        return Ok(false);
    }

    let mut waited = Duration::ZERO;
    while waited < limit {
        let state = local.current();
        match state.status(node) {
            Some(Status::Active) => request_drain(node, peers, local).await?,
            // A replica may go once it owns nothing; the set is fixed (ADR 0015), so the
            // leader keeps it listed as leaving instead of removing it.
            Some(Status::Leaving) if !state.shards().any(|shard| shard.involves(node)) => {
                return Ok(true);
            }
            Some(Status::Leaving) => {}
            // Dead is final: the crash path takes what the node still holds.
            Some(Status::Dead) => return Ok(false),
            // The leader removed the node, which it does only once the node holds nothing.
            None => return Ok(true),
        }

        runtime.sleep(LEAVE_TICK).await;
        waited = waited.saturating_add(LEAVE_TICK);
    }

    Ok(false)
}

/// Ask the local node, or the leader it names, to drain `node`. An unreachable leader is
/// logged; the next round asks again.
async fn request_drain(
    node: NodeId,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
) -> io::Result<()> {
    let Admission::NotLeader {
        leader: Some(leader),
    } = local.drain(node).await?
    else {
        return Ok(());
    };

    if let Err(error) = peers.drain(&leader, node).await {
        tracing::debug!(%error, leader, "drain request failed");
    }

    Ok(())
}
