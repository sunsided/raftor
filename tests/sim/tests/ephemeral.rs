//! An ephemeral member against the real control plane (issue #169): it joins a balancing,
//! maintained cluster and leaves again without ever owning or receiving a shard or
//! holding a vote, though the cluster has fewer stable nodes than voters.

use std::time::Duration;

use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_membership::leave;
use raftor_rt::SimRuntime;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::network::TcpPeers;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The ephemeral host.
const EPHEMERAL: &str = "node-3";

/// The id of `host`'s latest start, once it started.
fn id(members: &Members, host: &str) -> Option<NodeId> {
    members.ids.get(host).and_then(|ids| ids.last()).copied()
}

/// Whether the leader holds `node` as a shard owner, a Handoff target or a voter.
fn holds_anything(members: &Members, node: NodeId) -> bool {
    members.nodes.values().any(|control| {
        control.leader_view().is_some_and(|view| {
            view.voters.contains(&node)
                || control.current().shards().any(|shard| shard.involves(node))
        })
    })
}

/// Whether the leader lists `node` as an ephemeral member, no shard moves, and the two
/// stable hosts own every shard, half each give or take one.
fn settled(members: &Members, node: NodeId) -> bool {
    let (Some(first), Some(second)) = (id(members, "node-1"), id(members, "node-2")) else {
        return false;
    };
    members.nodes.values().any(|control| {
        let state = control.current();
        let owned = |host: NodeId| state.shards().filter(|s| s.owner == host).count();
        control.leader_view().is_some()
            && state.is_ephemeral(node)
            && state.shards().all(|shard| shard.moving_to.is_none())
            && owned(first).saturating_add(owned(second)) == state.shards().count()
            && owned(first).abs_diff(owned(second)) <= 1
    })
}

/// An ephemeral node joins two stable ones that balance shards and maintain three voters,
/// and leaves again: it never owns, receives or votes, and the leader removes it.
#[test]
fn an_ephemeral_member_joins_and_leaves_without_shards_or_votes() {
    for seed in SEEDS {
        let mut formation = Formation::with_grains(seed)
            .maintaining()
            .balancing(Duration::from_millis(500), Duration::from_millis(250));
        formation.add("node-1", true, static_discovery(&HOSTS));
        formation.add("node-2", false, static_discovery(&HOSTS));
        formation.add_ephemeral(EPHEMERAL, static_discovery(&HOSTS));

        let mut held = false;
        let ready = formation.run_until(Duration::from_secs(600), |members| {
            let Some(node) = id(members, EPHEMERAL) else {
                return false;
            };
            held |= holds_anything(members, node);
            members.joined.contains(EPHEMERAL) && settled(members, node)
        });
        assert!(ready, "seed {seed}: the cluster did not settle");
        assert!(
            !held,
            "seed {seed}: the ephemeral node held a shard or a vote"
        );

        let (node, control) = {
            let members = formation.shared.lock().unwrap();
            (
                id(&members, EPHEMERAL).unwrap(),
                members.nodes[EPHEMERAL].clone(),
            )
        };
        let stop = async move {
            let runtime = SimRuntime::new(seed);
            leave(
                node,
                &TcpPeers,
                &*control,
                &runtime,
                Duration::from_secs(60),
            )
            .await
        };
        let left = formation
            .run_client("sigterm", Duration::from_secs(120), stop)
            .expect("the leave finished");
        assert!(left.unwrap(), "seed {seed}: the ephemeral node held shards");

        formation.crash(EPHEMERAL);
        let gone = formation.run_until(Duration::from_secs(60), |members| {
            members.nodes.values().any(|control| {
                control.leader_view().is_some() && control.current().status(node).is_none()
            })
        });
        assert!(
            gone,
            "seed {seed}: the leader did not remove the ephemeral node"
        );
    }
}
