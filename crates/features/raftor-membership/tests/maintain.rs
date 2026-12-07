//! The leader's plan: promote responsive learners up to the configured odd voter count, and
//! declare silent members dead.

#[cfg(test)]
mod maintain {
    //! A `cfg(test)` module, so helpers may unwrap.

    use std::collections::BTreeMap;
    use std::collections::BTreeSet;
    use std::time::Duration;

    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::ControlState;
    use raftor_domain::control::LeaderView;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Settings;
    use raftor_membership::DEAD_AFTER;
    use raftor_membership::Plan;
    use raftor_membership::plan;

    /// A recent acknowledgement.
    const FRESH: Duration = Duration::from_millis(100);

    /// A cluster founded by node 1 for `voters` voters, which `members` joined.
    fn state(voters: u8, members: &[u64]) -> ControlState {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters },
        };
        state.apply(1, bootstrap).unwrap();
        for (index, &node) in (2..).zip(members) {
            state
                .apply(index, Command::Join { node: NodeId(node) })
                .unwrap();
        }
        state
    }

    /// Node ids as a set.
    fn ids(nodes: &[u64]) -> BTreeSet<NodeId> {
        nodes.iter().copied().map(NodeId).collect()
    }

    /// Node 1 leads `voters` and `learners`; every other node acknowledged `FRESH`ly.
    fn view(voters: &[u64], learners: &[u64]) -> LeaderView {
        let acks = voters
            .iter()
            .chain(learners)
            .filter(|&&node| node != 1)
            .map(|&node| (NodeId(node), Some(FRESH)))
            .collect();
        LeaderView {
            leader: NodeId(1),
            voters: ids(voters),
            learners: ids(learners),
            acks,
        }
    }

    /// How long each node has been silent, from the acknowledgements in `view`.
    fn silence(view: &LeaderView) -> BTreeMap<NodeId, Duration> {
        view.acks
            .iter()
            .map(|(&node, ack)| (node, ack.unwrap_or_default()))
            .collect()
    }

    /// The founder promotes responsive learners until three nodes vote.
    #[test]
    fn learners_become_voters() {
        let view = view(&[1], &[2, 3, 4]);
        let plan = plan(&view, &state(3, &[2, 3, 4]), &silence(&view));

        assert_eq!(
            plan,
            Plan {
                dead: vec![],
                voters: Some(ids(&[1, 2, 3])),
                removed: vec![],
            }
        );
    }

    /// An ephemeral learner never votes, even with fewer stable nodes than voters (issue
    /// #169): node 3 stays a learner, and with two stable nodes one votes.
    #[test]
    fn an_ephemeral_learner_never_votes() {
        let mut state = state(3, &[2]);
        state
            .apply(3, Command::JoinEphemeral { node: NodeId(3) })
            .unwrap();
        let view = view(&[1], &[2, 3]);

        assert_eq!(plan(&view, &state, &silence(&view)), Plan::default());
    }

    /// A dead ephemeral member that holds nothing is removed, while a dead stable one stays
    /// a learner in case it comes back (issue #170). So is a learner the control state no
    /// longer lists, whose removal from Raft failed after its `Leave`.
    #[test]
    fn dead_ephemeral_members_are_removed() {
        let mut state = state(3, &[2, 3]);
        state
            .apply(4, Command::JoinEphemeral { node: NodeId(4) })
            .unwrap();
        state.apply(5, Command::Dead { node: NodeId(3) }).unwrap();
        state.apply(6, Command::Dead { node: NodeId(4) }).unwrap();
        let view = view(&[1], &[2, 3, 4, 5]);

        let plan = plan(&view, &state, &silence(&view));
        assert_eq!(plan.removed, [NodeId(4), NodeId(5)]);
    }

    /// With two nodes, one votes: the voter count stays odd.
    #[test]
    fn voter_count_stays_odd() {
        let view = view(&[1], &[2]);

        assert_eq!(
            plan(&view, &state(3, &[2]), &silence(&view)),
            Plan::default()
        );
    }

    /// A learner that has not acknowledged this leader yet may be catching up: it waits.
    #[test]
    fn unacknowledged_learner_waits() {
        let mut view = view(&[1], &[2, 3]);
        view.acks.insert(NodeId(3), None);
        let plan = plan(&view, &state(3, &[2, 3]), &silence(&view));

        assert_eq!(plan, Plan::default());
    }

    /// A voter silent for `DEAD_AFTER` is declared dead and replaced by a learner (AC-9,
    /// AC-10).
    #[test]
    fn silent_voter_is_declared_dead_and_replaced() {
        let view = view(&[1, 2, 3], &[4]);
        let mut silent = silence(&view);
        silent.insert(NodeId(3), DEAD_AFTER);
        let plan = plan(&view, &state(3, &[2, 3, 4]), &silent);

        assert_eq!(
            plan,
            Plan {
                dead: vec![NodeId(3)],
                voters: Some(ids(&[1, 2, 4])),
                removed: vec![],
            }
        );
    }

    /// A node already dead is not declared again and gets no vote.
    #[test]
    fn dead_node_stays_out() {
        let mut state = state(3, &[2, 3]);
        state.apply(4, Command::Dead { node: NodeId(3) }).unwrap();
        let view = view(&[1, 2], &[3]);
        let mut silent = silence(&view);
        silent.insert(NodeId(3), DEAD_AFTER);

        assert_eq!(
            plan(&view, &state, &silent),
            Plan {
                dead: vec![],
                voters: Some(ids(&[1])),
                removed: vec![],
            }
        );
    }

    /// A leaving voter loses its vote at once; a leaving learner that holds no shard is
    /// removed.
    #[test]
    fn leaving_nodes_lose_their_vote_then_go() {
        let mut state = state(3, &[2, 3, 4, 5]);
        state.apply(6, Command::Drain { node: NodeId(3) }).unwrap();
        state.apply(7, Command::Drain { node: NodeId(5) }).unwrap();
        let view = view(&[1, 2, 3], &[4, 5]);

        assert_eq!(
            plan(&view, &state, &silence(&view)),
            Plan {
                dead: vec![],
                voters: Some(ids(&[1, 2, 4])),
                removed: vec![NodeId(5)],
            }
        );
    }

    /// A leaving leader hands its vote to the others, and keeps a leaving node that still
    /// owns shards: here, the founder owns every shard.
    #[test]
    fn leaving_leader_steps_down() {
        let mut state = state(3, &[2, 3, 4]);
        state.apply(5, Command::Drain { node: NodeId(1) }).unwrap();
        let view = view(&[1, 2, 3], &[4]);

        assert_eq!(
            plan(&view, &state, &silence(&view)),
            Plan {
                dead: vec![],
                voters: Some(ids(&[2, 3, 4])),
                removed: vec![],
            }
        );
    }

    /// A leader the control state does not list as active leaves the voters alone, rather
    /// than choosing an empty set.
    #[test]
    fn inactive_leader_keeps_the_voters() {
        let mut state = state(3, &[2, 3]);
        state.apply(4, Command::Dead { node: NodeId(1) }).unwrap();
        let view = view(&[1, 2, 3], &[]);

        assert_eq!(plan(&view, &state, &silence(&view)).voters, None);
    }

    /// Nothing changes before the cluster is bootstrapped.
    #[test]
    fn nothing_before_bootstrap() {
        let view = view(&[1], &[2]);

        assert_eq!(
            plan(&view, &ControlState::default(), &silence(&view)),
            Plan::default()
        );
    }
}
