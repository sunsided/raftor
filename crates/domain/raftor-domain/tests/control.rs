//! Property tests for the control-plane state machine (ADRs 0003 and 0010): epochs only
//! increase, the shards tile the hash space, split halves cover their parent exactly, and a
//! snapshot restores the same state.

#[cfg(test)]
mod control {
    //! The strategies and properties. A `cfg(test)` module, so the helpers may unwrap.

    use proptest::prelude::*;
    use raftor_domain::Epoch;
    use raftor_domain::GrainId;
    use raftor_domain::GrainKey;
    use raftor_domain::GrainTypeId;
    use raftor_domain::Uuid;
    use raftor_domain::control::CodeDigest;
    use raftor_domain::control::Command;
    use raftor_domain::control::ControlState;
    use raftor_domain::control::INITIAL_SHARDS;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Rejection;
    use raftor_domain::control::Settings;
    use raftor_domain::control::Status;

    /// The bootstrap node.
    const FOUNDER: NodeId = NodeId(1);

    /// A command whose shard and node are picked from the state it is applied to, so that
    /// most commands hit existing shards and members. Selectors wrap around.
    #[derive(Clone, Debug)]
    enum Op {
        /// Join the next unused node id.
        Join,
        /// Remove a member.
        Leave(usize),
        /// Declare a member dead.
        Dead(usize),
        /// Assign a shard to a member.
        Assign(usize, usize),
        /// Split a shard.
        Split(usize),
        /// Hand a shard off to a member.
        Begin(usize, usize),
        /// Complete a shard's Handoff.
        Complete(usize),
        /// Renew a member's shards.
        Renew(usize),
        /// Replicate a shard on its owner and two members.
        Replicate(usize, usize, usize),
    }

    /// Any [`Op`], splits weighted up so that tables get deep.
    fn op() -> impl Strategy<Value = Op> {
        let pick = || any::<usize>();
        prop_oneof![
            1 => Just(Op::Join),
            1 => pick().prop_map(Op::Leave),
            1 => pick().prop_map(Op::Dead),
            2 => (pick(), pick()).prop_map(|(s, n)| Op::Assign(s, n)),
            4 => pick().prop_map(Op::Split),
            2 => (pick(), pick()).prop_map(|(s, n)| Op::Begin(s, n)),
            2 => pick().prop_map(Op::Complete),
            1 => pick().prop_map(Op::Renew),
            1 => (pick(), pick(), pick()).prop_map(|(s, a, b)| Op::Replicate(s, a, b)),
        ]
    }

    /// The `n`th member, wrapping around.
    fn member(state: &ControlState, n: usize) -> NodeId {
        let members: Vec<_> = state.members().map(|(node, _)| node).collect();
        n.checked_rem(members.len())
            .and_then(|i| members.get(i).copied())
            .unwrap_or(FOUNDER)
    }

    /// The first hash of the `n`th shard, wrapping around.
    fn shard(state: &ControlState, n: usize) -> u64 {
        let count = state.shards().count();
        state
            .shards()
            .nth(n.checked_rem(count).unwrap())
            .unwrap()
            .first
    }

    /// The command `op` stands for in `state`; `next_node` is the id the next join uses.
    fn command(state: &ControlState, op: &Op, next_node: &mut u64) -> Command {
        match *op {
            Op::Join => {
                *next_node = next_node.checked_add(1).unwrap();
                Command::Join {
                    node: NodeId(*next_node),
                }
            }
            Op::Leave(n) => Command::Leave {
                node: member(state, n),
            },
            Op::Dead(n) => Command::Dead {
                node: member(state, n),
            },
            Op::Assign(s, n) => Command::Assign {
                shard: shard(state, s),
                owner: member(state, n),
            },
            Op::Split(s) => Command::Split {
                shard: shard(state, s),
            },
            Op::Begin(s, n) => Command::BeginHandoff {
                shard: shard(state, s),
                to: member(state, n),
            },
            Op::Complete(s) => Command::CompleteHandoff {
                shard: shard(state, s),
            },
            Op::Renew(n) => Command::Renew {
                node: member(state, n),
                incarnation: 1,
            },
            Op::Replicate(s, a, b) => {
                let shard = shard(state, s);
                let owner = state.shard(shard).unwrap().owner;
                Command::Replicate {
                    shard,
                    replicas: [owner, member(state, a), member(state, b)].into(),
                }
            }
        }
    }

    /// A cluster bootstrapped by [`FOUNDER`] at log index 1.
    fn bootstrapped() -> ControlState {
        let mut state = ControlState::default();
        state
            .apply(
                1,
                Command::Bootstrap {
                    cluster_id: Uuid::from_u128(7),
                    node: FOUNDER,
                    settings: Settings { voters: 3 },
                },
            )
            .unwrap();
        state
    }

    /// The epoch of the shard covering `hash`.
    fn epoch_at(state: &ControlState, hash: u64) -> Epoch {
        state.shard_of_hash(hash).unwrap().epoch
    }

    /// The shards cover `0..=u64::MAX` in order, without gaps or overlaps.
    fn assert_tiles(state: &ControlState) {
        let mut next = Some(0_u64);
        for shard in state.shards() {
            assert_eq!(Some(shard.first), next, "gap or overlap before {shard:?}");
            assert!(shard.first <= shard.last, "empty range {shard:?}");
            next = shard.last.checked_add(1);
        }
        assert_eq!(next, None, "the last shard ends before u64::MAX");
    }

    /// Owners, Handoff targets and replicas are members. Either may be dead, waiting for
    /// `Assign`. A replicated shard's owner and target are among its replicas (ADR 0015).
    fn assert_referential(state: &ControlState) {
        for shard in state.shards() {
            assert!(state.status(shard.owner).is_some(), "owner gone: {shard:?}");
            for replica in state.replicas(shard.first).into_iter().flatten() {
                assert!(state.status(*replica).is_some(), "replica gone: {shard:?}");
            }
            assert!(state.may_own(shard.first, shard.owner), "owner {shard:?}");
            if let Some(to) = shard.moving_to {
                assert!(state.status(to).is_some(), "target gone: {shard:?}");
                assert!(state.may_own(shard.first, to), "target {shard:?}");
            }
        }
    }

    proptest! {
        /// Under any command sequence, the epoch of any hash's shard never decreases, every
        /// change of it is to the applying index, and the shards keep tiling the space.
        #[test]
        fn epochs_only_increase(
            ops in proptest::collection::vec(op(), 0..200),
            probes in proptest::collection::vec(any::<u64>(), 16),
        ) {
            let mut state = bootstrapped();
            let mut next_node = FOUNDER.0;
            for (index, op) in (2_u64..).zip(&ops) {
                let before: Vec<_> = probes.iter().map(|&h| epoch_at(&state, h)).collect();
                let command = command(&state, op, &mut next_node);
                let unchanged = state.clone();
                let accepted = state.apply(index, command.clone()).is_ok();

                for (&hash, &old) in probes.iter().zip(&before) {
                    let new = epoch_at(&state, hash);
                    prop_assert!(new == old || new == Epoch(index), "{command:?} at {index}");
                }
                prop_assert_eq!(state.last_applied(), index);
                if !accepted {
                    prop_assert!(state.shards().eq(unchanged.shards()), "{command:?}");
                    prop_assert!(state.members().eq(unchanged.members()), "{command:?}");
                }
                assert_tiles(&state);
                assert_referential(&state);
            }
        }

        /// The two halves of a split cover the parent's range exactly, keep its owner and
        /// carry the splitting index as epoch.
        #[test]
        fn split_halves_cover_parent(splits in proptest::collection::vec(any::<usize>(), 1..64)) {
            let mut state = bootstrapped();
            for (index, n) in (2_u64..).zip(splits) {
                let first = shard(&state, n);
                let parent = state.shard(first).unwrap().clone();
                match state.apply(index, Command::Split { shard: first }) {
                    Ok(()) => {
                        let lower = state.shard(first).unwrap();
                        let upper_first = lower.last.checked_add(1).unwrap();
                        let upper = state.shard(upper_first).unwrap();
                        prop_assert_eq!(lower.first, parent.first);
                        prop_assert_eq!(upper.last, parent.last);
                        prop_assert_eq!(upper_first, upper.first);
                        prop_assert_eq!((lower.owner, upper.owner), (parent.owner, parent.owner));
                        prop_assert_eq!((lower.epoch, upper.epoch), (Epoch(index), Epoch(index)));
                        prop_assert_eq!(state.assigned(lower), Epoch(1), "splits keep the assignment");
                        prop_assert_eq!(state.assigned(upper), Epoch(1), "splits keep the assignment");
                    }
                    Err(rejection) => prop_assert_eq!(rejection, Rejection::TooSmall(first)),
                }
            }
        }

        /// Every hash maps to exactly one shard, and that shard contains it.
        #[test]
        fn every_hash_has_one_shard(
            splits in proptest::collection::vec(any::<usize>(), 0..64),
            hashes in proptest::collection::vec(any::<u64>(), 32),
        ) {
            let mut state = bootstrapped();
            for (index, n) in (2_u64..).zip(splits) {
                let first = shard(&state, n);
                let split = state.apply(index, Command::Split { shard: first });
                prop_assert!(matches!(split, Ok(()) | Err(Rejection::TooSmall(_))));
            }

            for hash in hashes {
                let holders = state.shards().filter(|s| s.contains(hash)).count();
                prop_assert_eq!(holders, 1);
                prop_assert!(state.shard_of_hash(hash).unwrap().contains(hash));
            }
        }

        /// A snapshot (the state, serialized) restores an equal state.
        #[test]
        fn snapshot_round_trips(ops in proptest::collection::vec(op(), 0..50)) {
            let mut state = bootstrapped();
            let mut next_node = FOUNDER.0;
            for (index, op) in (2_u64..).zip(&ops) {
                let command = command(&state, op, &mut next_node);
                // Rejected commands still advance the applied index.
                let _accepted = state.apply(index, command).is_ok();
            }

            let bytes = postcard::to_allocvec(&state).unwrap();
            let restored: ControlState = postcard::from_bytes(&bytes).unwrap();
            prop_assert_eq!(restored, state);
        }
    }

    /// A new cluster has its id, 256 equal shards owned by the founder, and the founder as
    /// its only, active member.
    #[test]
    fn bootstrap_creates_256_shards() {
        let state = bootstrapped();

        assert_eq!(state.cluster_id(), Some(Uuid::from_u128(7)));
        assert_eq!(state.settings(), Some(Settings { voters: 3 }));
        assert_eq!(
            state.members().collect::<Vec<_>>(),
            [(FOUNDER, Status::Active)]
        );
        assert_eq!(state.shards().count(), INITIAL_SHARDS);
        assert!(
            state
                .shards()
                .all(|s| s.owner == FOUNDER && s.epoch == Epoch(1))
        );
        assert!(state.shards().all(|s| s.last - s.first == u64::MAX >> 8));
        assert_tiles(&state);
    }

    /// A grain id finds the shard its stable hash falls in.
    #[test]
    fn grain_finds_its_shard() {
        let state = bootstrapped();
        let id = GrainId::new(GrainTypeId(1), GrainKey::from_u64(42));

        let shard = state.shard_of(&id).unwrap();

        assert!(shard.contains(id.shard_hash()));
        assert_eq!(
            ControlState::default().shard_of(&id),
            None,
            "no shards before bootstrap"
        );
    }

    /// A split keeps the Epoch the shard was assigned under, through a second split of the
    /// upper half, and assigning a half gives it its own (issue #160).
    #[test]
    fn splits_keep_the_assignment_epoch() {
        let mut state = bootstrapped();
        state.apply(2, Command::Split { shard: 0 }).unwrap();
        let upper = state.shard(0).unwrap().last.checked_add(1).unwrap();
        state.apply(3, Command::Split { shard: upper }).unwrap();
        let top = state.shard(upper).unwrap().last.checked_add(1).unwrap();
        for first in [0, upper, top] {
            let shard = state.shard(first).unwrap();
            assert_eq!(state.assigned(shard), Epoch(1), "shard {first:#x}");
        }

        state
            .apply(
                4,
                Command::Assign {
                    shard: upper,
                    owner: FOUNDER,
                },
            )
            .unwrap();
        let assigned = |first| state.assigned(state.shard(first).unwrap());
        assert_eq!(assigned(upper), Epoch(4), "assigned anew");
        assert_eq!((assigned(0), assigned(top)), (Epoch(1), Epoch(1)));
    }

    /// An ephemeral member is active but takes no shard and no replica, and leaving forgets
    /// its role (issue #169).
    #[test]
    fn an_ephemeral_member_takes_no_shard() {
        let mut state = bootstrapped();
        let node = NodeId(2);
        state.apply(2, Command::JoinEphemeral { node }).unwrap();
        assert_eq!(state.status(node), Some(Status::Active));
        assert!(state.is_ephemeral(node) && !state.takes_shards(node));

        let refused = Err(Rejection::EphemeralNode(node));
        let assign = Command::Assign {
            shard: 0,
            owner: node,
        };
        assert_eq!(state.apply(3, assign), refused);
        let handoff = Command::BeginHandoff { shard: 0, to: node };
        assert_eq!(state.apply(4, handoff), refused);
        let replicas = [FOUNDER, node, NodeId(3)].into();
        state.apply(5, Command::Join { node: NodeId(3) }).unwrap();
        let replicate = Command::Replicate { shard: 0, replicas };
        assert_eq!(state.apply(6, replicate), refused);

        state.apply(7, Command::Leave { node }).unwrap();
        assert!(!state.is_ephemeral(node));
    }

    /// A member states the digest of a grain type's code, replaces it on restart, clears
    /// it with none, and loses it when it leaves; members that run other code for the grain
    /// type are reported, dead ones not (issue #197).
    #[test]
    fn members_state_their_code() {
        let mut state = bootstrapped();
        let (old, new) = (CodeDigest::Sha256([1; 32]), CodeDigest::Sha256([2; 32]));
        let grain_type = GrainTypeId(7);
        let code = |node, digest| Command::Code {
            node: NodeId(node),
            grain_type,
            digest,
        };
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        state.apply(3, Command::Join { node: NodeId(3) }).unwrap();
        state.apply(4, code(1, Some(old))).unwrap();
        state.apply(5, code(2, Some(old))).unwrap();
        state.apply(6, code(3, Some(new))).unwrap();
        assert_eq!(state.code(NodeId(3), grain_type), Some(new));

        let others: Vec<_> = state.other_codes(grain_type, old).collect();
        assert_eq!(others, [(NodeId(3), new)]);
        let others: Vec<_> = state.other_codes(grain_type, new).collect();
        assert_eq!(others, [(FOUNDER, old), (NodeId(2), old)]);

        state.apply(7, code(2, Some(new))).unwrap();
        state.apply(8, Command::Dead { node: NodeId(3) }).unwrap();
        let others: Vec<_> = state.other_codes(grain_type, old).collect();
        assert_eq!(others, [(NodeId(2), new)], "a dead member runs nothing");

        state.apply(9, code(2, None)).unwrap();
        assert_eq!(state.code(NodeId(2), grain_type), None);
        state.apply(10, Command::Drain { node: NodeId(2) }).unwrap();
        state.apply(11, Command::Leave { node: NodeId(2) }).unwrap();
        assert_eq!(state.codes().count(), 2);
        let unknown = state.apply(12, code(9, Some(old)));
        assert_eq!(unknown, Err(Rejection::UnknownNode(NodeId(9))));
    }

    /// A Handoff moves ownership only when it completes, under the completing index.
    #[test]
    fn handoff_moves_owner_at_completion() {
        let mut state = bootstrapped();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();

        state
            .apply(
                3,
                Command::BeginHandoff {
                    shard: 0,
                    to: NodeId(2),
                },
            )
            .unwrap();
        assert_eq!(state.shard(0).unwrap().owner, FOUNDER);
        assert_eq!(
            state.apply(4, Command::Leave { node: NodeId(2) }),
            Err(Rejection::HoldsShard {
                node: NodeId(2),
                shard: 0
            }),
            "a receiving node cannot leave"
        );

        state
            .apply(5, Command::CompleteHandoff { shard: 0 })
            .unwrap();
        let shard = state.shard(0).unwrap();
        assert_eq!(
            (shard.owner, shard.epoch, shard.moving_to),
            (NodeId(2), Epoch(5), None)
        );
    }

    /// Commands that do not fit the state are rejected the same way on every node.
    #[test]
    fn misfit_commands_are_rejected() {
        let mut state = ControlState::default();
        assert_eq!(
            state.apply(1, Command::Join { node: NodeId(2) }),
            Err(Rejection::NotBootstrapped)
        );

        let mut state = bootstrapped();
        let settings = Settings { voters: 3 };
        let again = Command::Bootstrap {
            cluster_id: Uuid::nil(),
            node: NodeId(9),
            settings,
        };
        assert_eq!(state.apply(2, again), Err(Rejection::AlreadyBootstrapped));
        assert_eq!(
            state.apply(2, Command::Join { node: NodeId(2) }),
            Err(Rejection::IndexNotIncreasing {
                index: 2,
                last_applied: 2
            })
        );
        state.apply(3, Command::Join { node: NodeId(2) }).unwrap();
        state.apply(4, Command::Dead { node: NodeId(2) }).unwrap();
        assert_eq!(
            state.apply(
                5,
                Command::Assign {
                    shard: 0,
                    owner: NodeId(2)
                }
            ),
            Err(Rejection::DeadNode(NodeId(2)))
        );
        assert_eq!(
            state.apply(6, Command::Split { shard: 1 }),
            Err(Rejection::UnknownShard(1))
        );
        assert_eq!(
            state.apply(7, Command::Leave { node: FOUNDER }),
            Err(Rejection::HoldsShard {
                node: FOUNDER,
                shard: 0
            })
        );
        let even = Command::Bootstrap {
            cluster_id: Uuid::nil(),
            node: FOUNDER,
            settings: Settings { voters: 4 },
        };
        let mut fresh = ControlState::default();
        assert_eq!(fresh.apply(1, even), Err(Rejection::EvenVoterCount(4)));
        assert_eq!(
            fresh.cluster_id(),
            None,
            "a rejected bootstrap sets nothing"
        );
        assert_eq!(
            fresh.apply(2, Command::Split { shard: 0 }),
            Err(Rejection::NotBootstrapped)
        );
    }

    /// A Handoff target that died before completion cannot take over; `Assign` resolves it.
    /// A replicated shard takes an odd set of active nodes holding its owner, once; then
    /// it goes only to its replicas and is not split (issue #130, ADR 0015).
    #[test]
    fn replicated_shards_stay_on_replicas() {
        let mut state = bootstrapped();
        for (index, node) in (2..).zip(2..=4) {
            state
                .apply(index, Command::Join { node: NodeId(node) })
                .unwrap();
        }
        let shard = state.shards().next().unwrap().first;
        let replicate = |nodes: &[u64]| Command::Replicate {
            shard,
            replicas: nodes.iter().copied().map(NodeId).collect(),
        };
        assert_eq!(
            state.apply(5, replicate(&[2, 3, 4])),
            Err(Rejection::InvalidReplicas(shard)),
            "without its owner"
        );
        assert_eq!(
            state.apply(6, replicate(&[1, 2])),
            Err(Rejection::InvalidReplicas(shard)),
            "even"
        );
        state.apply(7, replicate(&[1, 2, 3])).unwrap();
        assert_eq!(
            state.apply(8, replicate(&[1, 2, 4])),
            Err(Rejection::Replicated(shard)),
            "fixed once given"
        );

        let stranger = NodeId(4);
        let not_replica = Err(Rejection::NotReplica {
            node: stranger,
            shard,
        });
        let assign = Command::Assign {
            shard,
            owner: stranger,
        };
        assert_eq!(state.apply(9, assign), not_replica);
        let begin = Command::BeginHandoff {
            shard,
            to: stranger,
        };
        assert_eq!(state.apply(10, begin), not_replica);
        let split = Command::Split { shard };
        assert_eq!(state.apply(11, split), Err(Rejection::Replicated(shard)));

        let begin = Command::BeginHandoff {
            shard,
            to: NodeId(2),
        };
        state.apply(12, begin).unwrap();
        state.apply(13, Command::CompleteHandoff { shard }).unwrap();
        assert_eq!(state.shard(shard).unwrap().owner, NodeId(2));
    }

    /// A node that only replicates a shard cannot leave: its replica set is given once, so
    /// the shard's Raft group could never be repaired.
    #[test]
    fn a_replica_cannot_leave() {
        let mut state = bootstrapped();
        for (index, node) in (2..).zip(2..=3) {
            state
                .apply(index, Command::Join { node: NodeId(node) })
                .unwrap();
        }
        let shard = state.shards().next().unwrap().first;
        let replicas = [1, 2, 3].into_iter().map(NodeId).collect();
        state
            .apply(4, Command::Replicate { shard, replicas })
            .unwrap();

        let node = NodeId(2);
        assert_eq!(state.held_by(node), Some(shard));
        assert_eq!(
            state.apply(5, Command::Leave { node }),
            Err(Rejection::HoldsShard { node, shard })
        );
    }

    #[test]
    fn dead_target_cannot_complete_handoff() {
        let mut state = bootstrapped();
        state.apply(2, Command::Join { node: NodeId(3) }).unwrap();
        let begin = Command::BeginHandoff {
            shard: 0,
            to: NodeId(3),
        };
        state.apply(3, begin).unwrap();
        state.apply(4, Command::Dead { node: NodeId(3) }).unwrap();
        assert_eq!(
            state.apply(5, Command::CompleteHandoff { shard: 0 }),
            Err(Rejection::DeadNode(NodeId(3))),
            "a target that died mid-Handoff cannot take over"
        );
        let assign = Command::Assign {
            shard: 0,
            owner: FOUNDER,
        };
        state.apply(6, assign).unwrap();
        assert_eq!(
            state.shard(0).unwrap().moving_to,
            None,
            "Assign ends the Handoff"
        );
    }

    /// `Renew` gives the node's shards, and only those, a new Epoch, and records its
    /// incarnation; a non-member cannot renew.
    #[test]
    fn renew_moves_only_the_nodes_epochs() {
        let mut state = bootstrapped();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        let assign = Command::Assign {
            shard: 0,
            owner: NodeId(2),
        };
        state.apply(3, assign).unwrap();
        let last = state.shards().last().unwrap().first;
        assert_eq!(state.incarnation(FOUNDER), None);

        let renew = Command::Renew {
            node: FOUNDER,
            incarnation: 9,
        };
        state.apply(4, renew).unwrap();
        assert_eq!(epoch_at(&state, last), Epoch(4));
        assert_eq!(
            epoch_at(&state, 0),
            Epoch(3),
            "node 2's shard keeps its Epoch"
        );
        assert_eq!(state.incarnation(FOUNDER), Some(9));

        let stranger = Command::Renew {
            node: NodeId(8),
            incarnation: 1,
        };
        assert_eq!(
            state.apply(5, stranger),
            Err(Rejection::UnknownNode(NodeId(8)))
        );

        let begin = Command::BeginHandoff {
            shard: last,
            to: NodeId(2),
        };
        state.apply(6, begin).unwrap();
        state
            .apply(
                7,
                Command::Renew {
                    node: FOUNDER,
                    incarnation: 10,
                },
            )
            .unwrap();
        assert_eq!(
            epoch_at(&state, last),
            Epoch(4),
            "a moving shard keeps its Epoch"
        );

        state.apply(8, Command::Dead { node: NodeId(2) }).unwrap();
        let dead = Command::Renew {
            node: NodeId(2),
            incarnation: 1,
        };
        assert_eq!(state.apply(9, dead), Err(Rejection::DeadNode(NodeId(2))));
    }
}
