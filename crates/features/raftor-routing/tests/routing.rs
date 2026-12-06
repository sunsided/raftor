//! A router resolves grains to their Shard Owner and Epoch, and a refresh waits for the
//! table version a receiver reported.

#[cfg(test)]
mod routing {
    //! A `cfg(test)` module, so helpers may unwrap.

    use std::sync::Arc;
    use std::time::Duration;

    use raftor_domain::BoxFuture;
    use raftor_domain::Epoch;
    use raftor_domain::GrainId;
    use raftor_domain::GrainKey;
    use raftor_domain::GrainTypeId;
    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::ControlState;
    use raftor_domain::control::ControlView;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Settings;
    use raftor_routing::Route;
    use raftor_routing::Router;
    use tokio::sync::watch;

    /// A control view whose state the test sets.
    struct View(watch::Sender<Arc<ControlState>>);

    impl ControlView for View {
        fn current(&self) -> Arc<ControlState> {
            self.0.borrow().clone()
        }

        fn applied_past(&self, index: u64) -> BoxFuture<'_, Arc<ControlState>> {
            let mut changes = self.0.subscribe();
            Box::pin(async move {
                changes
                    .wait_for(|state| state.last_applied() > index)
                    .await
                    .unwrap()
                    .clone()
            })
        }
    }

    /// A cluster that node 1 founded at index 1 and node 2 joined at index 2.
    fn founded() -> ControlState {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 1 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        state
    }

    /// Some grain.
    fn grain() -> GrainId {
        GrainId::new(GrainTypeId(7), GrainKey::from_u64(42))
    }

    /// Before bootstrap there is no route.
    #[test]
    fn no_route_before_bootstrap() {
        let view = Arc::new(View(watch::Sender::new(Arc::default())));

        assert_eq!(Router::new(view).route(&grain()), None);
    }

    /// The route names the shard's owner and Epoch and the table version it came from.
    #[test]
    fn route_names_owner_and_epoch() {
        let state = founded();
        let shard = state.shard_of(&grain()).unwrap().first;
        let router = Router::new(Arc::new(View(watch::Sender::new(Arc::new(state)))));

        assert_eq!(
            router.route(&grain()),
            Some(Route {
                owner: NodeId(1),
                shard,
                epoch: Epoch(1),
                table_version: 2,
            })
        );
    }

    /// A refresh to a version the node has not applied waits for it and returns the new
    /// owner.
    #[tokio::test(start_paused = true)]
    async fn refresh_waits_for_the_reported_version() {
        let state = founded();
        let shard = state.shard_of(&grain()).unwrap().first;
        let view = Arc::new(View(watch::Sender::new(Arc::new(state.clone()))));
        let router = Router::new(view.clone());

        let refreshed = tokio::spawn({
            let router = router.clone();
            async move { router.refresh(&grain(), 3).await }
        });
        // The paused clock advances only once every task is idle, so the refresh has run up
        // to its wait by the time this sleep returns.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !refreshed.is_finished(),
            "returned before version 3 was applied"
        );

        let mut moved = state;
        moved
            .apply(
                3,
                Command::Assign {
                    shard,
                    owner: NodeId(2),
                },
            )
            .unwrap();
        view.0.send_replace(Arc::new(moved));

        let route = refreshed.await.unwrap().unwrap();
        assert_eq!(
            (route.owner, route.epoch, route.table_version),
            (NodeId(2), Epoch(3), 3)
        );
    }

    /// A refresh to a version the node already has returns at once.
    #[tokio::test(start_paused = true)]
    async fn refresh_to_a_known_version_returns_at_once() {
        let router = Router::new(Arc::new(View(watch::Sender::new(Arc::new(founded())))));

        assert_eq!(router.refresh(&grain(), 2).await, router.route(&grain()));
    }
}
