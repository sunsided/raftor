//! The control state machine applies commands, publishes the state to its views, and
//! restores an equal state from its own snapshot.

#[cfg(test)]
mod state_machine {
    //! Tests over a minimal type configuration. A `cfg(test)` module, so helpers may unwrap.

    use futures_util::stream;
    use openraft::RaftSnapshotBuilder;
    use openraft::entry::RaftEntry;
    use openraft::storage::RaftStateMachine;
    use openraft::testing::log_id;
    use raftor_control::ControlStateMachine;
    use raftor_domain::InterfaceId;
    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::ControlView;
    use raftor_domain::control::INITIAL_SHARDS;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Rejection;
    use raftor_domain::control::Settings;
    use raftor_domain::control::Versions;

    openraft::declare_raft_types!(
        /// Control-plane commands with openraft's defaults for everything else.
        TestConfig:
            D = Command,
            R = Result<(), Rejection>,
            Node = openraft::BasicNode,
    );

    /// The state machine under test.
    type Machine = ControlStateMachine<TestConfig>;

    /// Apply `command` as a normal entry at `index`, without a responder.
    async fn apply(machine: &mut Machine, index: u64, command: Command) {
        let entry = <TestConfig as openraft::RaftTypeConfig>::Entry::new_normal(
            log_id::<TestConfig>(1, 1, index),
            command,
        );
        machine
            .apply(stream::iter([Ok((entry, None))]))
            .await
            .unwrap();
    }

    /// Bootstrap with node 1 at index 1.
    fn bootstrap() -> Command {
        Command::Bootstrap {
            cluster_id: Uuid::from_u128(9),
            node: NodeId(1),
            settings: Settings { voters: 3 },
        }
    }

    /// Applied commands reach the view, and a waiter wakes once its index is passed.
    #[tokio::test]
    async fn view_follows_applied_commands() {
        let mut machine = Machine::default();
        let view = machine.clone();
        let waiter = tokio::spawn(async move { view.applied_past(1).await });

        apply(&mut machine, 1, bootstrap()).await;
        assert_eq!(machine.current().shards().count(), INITIAL_SHARDS);
        // Let the waiter run and see index 1, which is not past 1.
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "index 1 is not past 1");

        apply(&mut machine, 2, Command::Join { node: NodeId(2) }).await;
        let seen = waiter.await.unwrap();
        assert!(seen.status(NodeId(2)).is_some());
        assert_eq!(machine.applied_past(0).await.last_applied(), 2);
    }

    /// A snapshot installed on a fresh machine restores the state and publishes it.
    #[tokio::test]
    async fn snapshot_restores_state() {
        let mut machine = Machine::default();
        apply(&mut machine, 1, bootstrap()).await;
        apply(&mut machine, 2, Command::Split { shard: 0 }).await;

        let snapshot = machine.build_snapshot().await.unwrap();
        let mut restored = Machine::default();
        restored
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();

        assert_eq!(restored.current(), machine.current());
        assert_eq!(restored.last_applied(), machine.last_applied());
        assert!(restored.get_current_snapshot().await.unwrap().is_some());
    }

    /// A snapshot written before members stated their versions (format 1, issue #123)
    /// still installs: its bytes are this format's without the last field, an empty map.
    #[tokio::test]
    async fn snapshot_before_versions_installs() {
        let mut machine = Machine::default();
        apply(&mut machine, 1, bootstrap()).await;
        let snapshot = machine.build_snapshot().await.unwrap();
        let mut data = snapshot.snapshot.into_inner();
        assert_eq!(data.pop(), Some(0), "the empty map of incarnations ends it");
        assert_eq!(
            data.pop(),
            Some(0),
            "the empty map of served versions comes before it"
        );
        *data.first_mut().unwrap() = 1;

        let mut restored = Machine::default();
        restored
            .install_snapshot(&snapshot.meta, std::io::Cursor::new(data))
            .await
            .unwrap();

        assert_eq!(restored.current(), machine.current());
    }

    /// Snapshots written before code digests (format 6, issue #197), before ephemeral
    /// members (format 5, issue #169), before split
    /// shards kept their assignment Epochs (format 4, issue #160), before shards had replicas (format 3, issue #130), before members
    /// had incarnations (format 2, issue #127) and before they stated versions (format 1,
    /// issue #123) still install: their bytes are this format's without the last fields,
    /// each an empty map.
    #[tokio::test]
    async fn older_snapshots_install() {
        let mut machine = Machine::default();
        apply(&mut machine, 1, bootstrap()).await;
        let snapshot = machine.build_snapshot().await.unwrap();
        let current = snapshot.snapshot.into_inner();

        for (format, missing) in [(6, 1), (5, 2), (4, 3), (3, 4), (2, 5), (1, 6)] {
            let mut data = current.clone();
            for _ in 0..missing {
                assert_eq!(data.pop(), Some(0), "an empty map ends format {format}");
            }
            *data.first_mut().unwrap() = format;

            let mut restored = Machine::default();
            restored
                .install_snapshot(&snapshot.meta, std::io::Cursor::new(data))
                .await
                .unwrap();
            assert_eq!(restored.current(), machine.current(), "format {format}");
        }
    }

    /// A member's stated versions survive a snapshot, and a later statement replaces them.
    #[tokio::test]
    async fn served_versions_survive_a_snapshot() {
        let mut machine = Machine::default();
        apply(&mut machine, 1, bootstrap()).await;
        let (node, interface) = (NodeId(1), InterfaceId(7));
        let serve = |min, max| Command::Serve {
            node,
            interface,
            versions: Versions { min, max },
        };
        apply(&mut machine, 2, serve(1, 1)).await;
        apply(&mut machine, 3, serve(1, 2)).await;

        let snapshot = machine.build_snapshot().await.unwrap();
        let mut restored = Machine::default();
        restored
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();

        let versions = restored.current().versions(node, interface);
        assert_eq!(versions, Some(Versions { min: 1, max: 2 }));
    }

    /// A snapshot of another format version is refused instead of decoded.
    #[tokio::test]
    async fn foreign_snapshot_format_is_refused() {
        let mut machine = Machine::default();
        apply(&mut machine, 1, bootstrap()).await;
        let snapshot = machine.build_snapshot().await.unwrap();
        let mut data = snapshot.snapshot.into_inner();
        *data.first_mut().unwrap() = 99;

        let error = Machine::default()
            .install_snapshot(&snapshot.meta, std::io::Cursor::new(data))
            .await
            .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }
}
