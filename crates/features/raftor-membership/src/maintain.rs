//! Voter maintenance and dead-node detection on the leader (ADR 0010).
//!
//! Every node runs [`maintain()`] once it is a member; it acts only while its node leads.
//! Each tick:
//!
//! ```mermaid
//! flowchart LR
//!     tick([tick]) --> leads{leads?}
//!     leads -- no --> forget[forget silences] --> tick
//!     leads -- yes --> silence[track how long each node is silent]
//!     silence --> plan[plan]
//!     plan --> dead[declare silent members dead]
//!     dead --> voters[set the voter set]
//!     voters --> tick
//! ```
//!
//! A member silent for [`DEAD_AFTER`] is declared dead and loses its vote. The voters are
//! the leader, then the other responsive voters, then responsive learners by id, up to the
//! configured count and always odd.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::time::Duration;

use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::LeaderView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_rt::Runtime;

/// How often the leader checks the group.
pub const TICK: Duration = Duration::from_millis(500);

/// How long a node may go without acknowledging the leader before it is declared dead.
pub const DEAD_AFTER: Duration = Duration::from_secs(5);

/// What the leader changes in one tick.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// Active members to declare dead, by id.
    pub dead: Vec<NodeId>,
    /// The new voter set; `None` when the current one stays.
    pub voters: Option<BTreeSet<NodeId>>,
}

/// Keep the voter count and declare silent nodes dead, forever, while this node leads.
///
/// Errors of one tick are logged and the next tick tries again.
pub async fn maintain(local: &dyn ControlNode, runtime: &dyn Runtime) {
    let mut unacked = BTreeMap::new();
    loop {
        runtime.sleep(TICK).await;
        let Some(view) = local.leader_view() else {
            unacked.clear();
            continue;
        };

        let silence = track_silence(&view, &mut unacked);
        let plan = plan(&view, &local.current(), &silence);
        if let Err(error) = carry_out(local, plan).await {
            tracing::debug!(%error, "voter maintenance failed");
        }
    }
}

/// How long each node has been silent: its last acknowledgement's age, or, for a node that
/// has not acknowledged this leader yet, the ticks counted in `unacked` since it was seen.
fn track_silence(
    view: &LeaderView,
    unacked: &mut BTreeMap<NodeId, Duration>,
) -> BTreeMap<NodeId, Duration> {
    unacked.retain(|node, _| view.acks.get(node) == Some(&None));

    view.acks
        .iter()
        .map(|(&node, &ack)| {
            let silent = ack.unwrap_or_else(|| {
                let counted = unacked.entry(node).or_default();
                *counted = counted.saturating_add(TICK);
                *counted
            });
            (node, silent)
        })
        .collect()
}

/// Declare the planned nodes dead, then change the voters. A failure on one node does not
/// stop the others or the voter change; the first error is returned.
async fn carry_out(local: &dyn ControlNode, plan: Plan) -> io::Result<()> {
    let mut outcome = Ok(());
    for node in plan.dead {
        let declared = local.declare_dead(node).await;
        outcome = outcome.and(declared);
    }

    if let Some(voters) = plan.voters {
        let changed = local.set_voters(voters).await;
        outcome = outcome.and(changed);
    }

    outcome
}

/// What the leader of `view` changes, given the committed `state` and how long each other
/// node has been `silent`. Nothing before the cluster is bootstrapped.
#[must_use]
pub fn plan(view: &LeaderView, state: &ControlState, silent: &BTreeMap<NodeId, Duration>) -> Plan {
    let Some(settings) = state.settings() else {
        return Plan::default();
    };

    let responsive = |node: &NodeId| {
        *node == view.leader || silent.get(node).is_some_and(|age| *age < DEAD_AFTER)
    };
    let active = |node: &NodeId| state.status(*node) == Some(Status::Active);
    let dead = silent
        .keys()
        .filter(|node| active(node) && !responsive(node))
        .copied()
        .collect();

    // Learners must have acknowledged this leader: one that never did may still be catching up.
    let acked = |node: &&NodeId| view.acks.get(*node).is_some_and(Option::is_some);
    let candidates = std::iter::once(view.leader)
        .chain(view.voters.iter().copied().filter(|n| *n != view.leader))
        .chain(view.learners.iter().filter(acked).copied())
        .filter(|node| active(node) && responsive(node));
    let mut chosen: Vec<NodeId> = candidates.collect();
    chosen.truncate(odd_at_most(usize::from(settings.voters).min(chosen.len())));
    let chosen: BTreeSet<NodeId> = chosen.into_iter().collect();

    // A leader the control state does not list as active chooses nobody; never empty the
    // voter set on its word.
    let keeps_leader = chosen.contains(&view.leader);
    Plan {
        dead,
        voters: (keeps_leader && chosen != view.voters).then_some(chosen),
    }
}

/// The largest odd number not above `n`, and at least one.
fn odd_at_most(n: usize) -> usize {
    if n.is_multiple_of(2) {
        n.saturating_sub(1).max(1)
    } else {
        n
    }
}
